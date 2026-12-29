(() => {
  var __getOwnPropNames = Object.getOwnPropertyNames;
  var __require = /* @__PURE__ */ ((x) => typeof require !== "undefined" ? require : typeof Proxy !== "undefined" ? new Proxy(x, {
    get: (a, b) => (typeof require !== "undefined" ? require : a)[b]
  }) : x)(function(x) {
    if (typeof require !== "undefined") return require.apply(this, arguments);
    throw Error('Dynamic require of "' + x + '" is not supported');
  });
  var __commonJS = (cb, mod) => function __require2() {
    try {
      return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
    } catch (e) {
      throw mod = 0, e;
    }
  };

  // addon/ios-fetch.js
  var require_ios_fetch = __commonJS({
    "addon/ios-fetch.js"(exports, module) {
      "use strict";
      var http = __require("node:http");
      var https = __require("node:https");
      var zlib = __require("node:zlib");
      var { Readable } = __require("node:stream");
      var LiteHeaders = class {
        constructor(raw) {
          this._map = /* @__PURE__ */ new Map();
          for (const [k, v] of Object.entries(raw || {})) {
            if (v === void 0 || v === null) continue;
            this._map.set(String(k).toLowerCase(), v);
          }
        }
        get(name) {
          const v = this._map.get(String(name).toLowerCase());
          if (v === void 0) return null;
          return Array.isArray(v) ? v.join(", ") : String(v);
        }
        has(name) {
          return this._map.has(String(name).toLowerCase());
        }
        getSetCookie() {
          const v = this._map.get("set-cookie");
          if (!v) return [];
          return Array.isArray(v) ? v.slice() : [String(v)];
        }
        forEach(fn) {
          for (const [k, v] of this._map) fn(v, k, this);
        }
        entries() {
          return this._map.entries();
        }
      };
      var LiteResponse = class {
        constructor(status, statusText, headers, rawNodeStream, url) {
          this.status = status;
          this.statusText = statusText || "";
          this.ok = status >= 200 && status < 300;
          this.headers = new LiteHeaders(headers);
          this._rawNodeStream = rawNodeStream || null;
          this._webStream = null;
          this.url = url || "";
          this.redirected = false;
          this._consumed = null;
        }
        // Create the Web stream lazily: Readable.toWeb() puts the Node stream into
        // flowing mode and would drain it before json()/text() can read it.
        get body() {
          if (!this._rawNodeStream) return null;
          if (!this._webStream) this._webStream = Readable.toWeb(this._rawNodeStream);
          return this._webStream;
        }
        async _consume() {
          if (this._consumed) return this._consumed;
          this._consumed = new Promise((resolve, reject) => {
            const chunks = [];
            const collect = (src) => {
              src.on("data", (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
              src.on("end", () => resolve(Buffer.concat(chunks)));
              src.on("error", reject);
            };
            if (this._webStream && !this._rawNodeStream) {
              (async () => {
                try {
                  const reader = this._webStream.getReader();
                  for (; ; ) {
                    const { done, value } = await reader.read();
                    if (done) break;
                    chunks.push(Buffer.from(value));
                  }
                  resolve(Buffer.concat(chunks));
                } catch (e) {
                  reject(e);
                }
              })();
              return;
            }
            if (!this._rawNodeStream) {
              resolve(Buffer.alloc(0));
              return;
            }
            if (this._webStream) {
              (async () => {
                try {
                  const reader = this._webStream.getReader();
                  for (; ; ) {
                    const { done, value } = await reader.read();
                    if (done) break;
                    chunks.push(Buffer.from(value));
                  }
                  resolve(Buffer.concat(chunks));
                } catch (e) {
                  reject(e);
                }
              })();
              return;
            }
            collect(this._rawNodeStream);
          });
          return this._consumed;
        }
        async arrayBuffer() {
          const buf = await this._consume();
          return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength);
        }
        async text() {
          return (await this._consume()).toString("utf8");
        }
        async json() {
          return JSON.parse(await this.text());
        }
      };
      function normalizeHeaders(input) {
        const out = {};
        if (!input) return out;
        if (typeof input.entries === "function") {
          for (const [k, v] of input.entries()) out[String(k)] = String(v);
        } else if (Array.isArray(input)) {
          for (const [k, v] of input) out[String(k)] = String(v);
        } else {
          for (const [k, v] of Object.entries(input)) if (v !== void 0 && v !== null) out[k] = String(v);
        }
        return out;
      }
      function decodeStream(res) {
        const enc = String(res.headers["content-encoding"] || "").toLowerCase();
        if (enc === "gzip" || enc === "x-gzip") return res.pipe(zlib.createGunzip());
        if (enc === "deflate") return res.pipe(zlib.createInflate());
        if (enc === "br" && zlib.createBrotliDecompress) return res.pipe(zlib.createBrotliDecompress());
        return res;
      }
      function makeAbortError(signal) {
        const reason = signal && signal.reason;
        if (reason instanceof Error) return reason;
        const err = new Error("This operation was aborted");
        err.name = "AbortError";
        return err;
      }
      function requestOnce(url, options) {
        return new Promise((resolve, reject) => {
          let parsed;
          try {
            parsed = new URL(url);
          } catch (e) {
            reject(new TypeError(`Invalid URL: ${url}`));
            return;
          }
          const isHttps = parsed.protocol === "https:";
          const mod = isHttps ? https : http;
          const headers = normalizeHeaders(options.headers);
          const lower = new Set(Object.keys(headers).map((k) => k.toLowerCase()));
          if (!lower.has("accept-encoding")) headers["Accept-Encoding"] = "gzip, deflate, br";
          if (!lower.has("accept")) headers.Accept = "*/*";
          if (!lower.has("user-agent")) headers["User-Agent"] = "DeutschUltra-iOS/1.5";
          const signal = options.signal;
          let body = options.body;
          let bodyBuf = null;
          if (body !== void 0 && body !== null) {
            if (typeof body === "string") bodyBuf = Buffer.from(body, "utf8");
            else if (Buffer.isBuffer(body)) bodyBuf = body;
            else if (body instanceof Uint8Array) bodyBuf = Buffer.from(body);
            else bodyBuf = Buffer.from(String(body), "utf8");
            if (!lower.has("content-length")) headers["Content-Length"] = String(bodyBuf.length);
          }
          const req = mod.request({
            protocol: parsed.protocol,
            hostname: parsed.hostname,
            port: parsed.port || (isHttps ? 443 : 80),
            path: parsed.pathname + parsed.search,
            method: (options.method || "GET").toUpperCase(),
            headers
          }, (res) => resolve({ res, parsed }));
          const onAbort = () => {
            try {
              req.destroy(makeAbortError(signal));
            } catch {
            }
          };
          if (signal) {
            if (signal.aborted) {
              onAbort();
            } else if (typeof signal.addEventListener === "function") signal.addEventListener("abort", onAbort, { once: true });
          }
          req.on("error", (err) => {
            if (signal && typeof signal.removeEventListener === "function") signal.removeEventListener("abort", onAbort);
            reject(err);
          });
          if (bodyBuf) req.write(bodyBuf);
          req.end();
        });
      }
      async function fetchLite(input, init = {}) {
        let url = typeof input === "string" ? input : input && input.url || String(input);
        let options = { ...init };
        const redirectMode = options.redirect || "follow";
        let method = (options.method || "GET").toUpperCase();
        for (let hop = 0; hop <= 6; hop++) {
          const { res } = await requestOnce(url, options);
          const status = res.statusCode || 0;
          const location = res.headers.location;
          if (redirectMode === "follow" && location && [301, 302, 303, 307, 308].includes(status)) {
            try {
              res.resume();
            } catch {
            }
            const next = new URL(location, url).toString();
            if (status === 303 || (status === 301 || status === 302) && method === "POST") {
              method = "GET";
              options = { ...options, method: "GET", body: void 0 };
              const h = normalizeHeaders(options.headers);
              delete h["Content-Type"];
              delete h["content-type"];
              delete h["Content-Length"];
              delete h["content-length"];
              options.headers = h;
            }
            url = next;
            continue;
          }
          const outHeaders = { ...res.headers };
          const outStream = decodeStream(res);
          const hasBody = !(method === "HEAD" || status === 204 || status === 304);
          const response = new LiteResponse(status, res.statusMessage, outHeaders, hasBody ? outStream : null, url);
          response.redirected = hop > 0;
          return response;
        }
        throw new TypeError("Too many redirects");
      }
      module.exports = { fetch: fetchLite, LiteResponse, LiteHeaders };
    }
  });

  // addon/filter.js
  var require_filter = __commonJS({
    "addon/filter.js"(exports, module) {
      "use strict";
      var DE_FLAG = "\u{1F1E9}\u{1F1EA}";
      var FLAG_RE = /[\u{1F1E6}-\u{1F1FF}]{2}/gu;
      var SUBTITLE_ONLY_PATTERNS = [
        /\b(?:german|ger)\s+sub(?:s|titles?|bed)?\b/g,
        /\bdeutsche[rn]?\s+untertitel\b/g,
        /\buntertitel\s+deutsch\b/g,
        /\bsubs?\s+(?:german|ger)\b/g
      ];
      var STRONG_DE_TOKENS = /* @__PURE__ */ new Set([
        "german",
        "deutsch",
        "deutsche",
        "deutscher",
        "deutschen",
        "deutschsprachig",
        "ger",
        "deu",
        "aleman",
        "allemand",
        "tedesco"
      ]);
      var NON_GERMAN_ONLY_FLAGS = /* @__PURE__ */ new Set([
        "en",
        "fr",
        "it",
        "es",
        "pt",
        "ru",
        "pl",
        "cs",
        "hu",
        "tr",
        "nl",
        "da",
        "sv",
        "no",
        "fi",
        "ja",
        "ko",
        "zh",
        "ar",
        "hi",
        "ta",
        "te",
        "th",
        "vi",
        "id",
        "ms",
        "uk",
        "ro",
        "bg",
        "sr",
        "hr",
        "el",
        "he"
      ]);
      function stripAccents(value) {
        return String(value || "").normalize("NFD").replace(/[\u0300-\u036f]/g, "");
      }
      function normalizeForTokens(value) {
        let t = stripAccents(String(value || "").toLowerCase());
        t = t.replace(/german(dl|dual|multi|sub|subs|subbed|dub|dubbed)/g, "german $1");
        t = t.replace(/\bger(dl|dual|multi|sub|subs|subbed|dub|dubbed)\b/g, "ger $1");
        t = t.replace(/multi(\d+)/g, "multi");
        t = t.replace(/[^a-z0-9]+/g, " ").trim();
        return t;
      }
      function removeSubtitleOnlyPhrases(normalized) {
        let t = normalized;
        for (const re of SUBTITLE_ONLY_PATTERNS) t = t.replace(re, " ");
        return t.replace(/\s+/g, " ").trim();
      }
      function collectFlags(text) {
        const flags = /* @__PURE__ */ new Set();
        for (const match of String(text || "").matchAll(FLAG_RE)) flags.add(match[0]);
        return flags;
      }
      function flagToCode(flag) {
        return [...flag].map((ch) => String.fromCharCode(ch.codePointAt(0) - 127462 + 65)).join("").toLowerCase();
      }
      function detectGermanAudio(primaryText, flags, options = {}) {
        const { upstreamId = "", languageFilteredUpstream = false, explicitAudioFlags = false, verifiedAudio = false } = options;
        const rawLower = stripAccents(String(primaryText || "").toLowerCase());
        let tokens = normalizeForTokens(rawLower);
        tokens = removeSubtitleOnlyPhrases(tokens);
        const list = tokens ? tokens.split(" ") : [];
        const tokenSet = new Set(list);
        const strong = list.some((t) => STRONG_DE_TOKENS.has(t));
        const hasMulti = tokenSet.has("multi") || tokenSet.has("multilingual") || tokenSet.has("multilang");
        const hasDual = tokenSet.has("dual");
        const hasDe = tokenSet.has("de");
        const uniqueFlags = flags instanceof Set ? flags : new Set(flags || []);
        const hasDeFlag = uniqueFlags.has(DE_FLAG);
        const nonDeFlags = [...uniqueFlags].filter((f) => f !== DE_FLAG).map(flagToCode).filter((c) => NON_GERMAN_ONLY_FLAGS.has(c));
        const flagCount = uniqueFlags.size;
        if (verifiedAudio) return { ok: true, evidence: "ffprobe-audio", strength: 2, hasMulti, hasDeFlag };
        if (explicitAudioFlags && hasDeFlag) return { ok: true, evidence: "explicit-audio-language", strength: 3, hasMulti, hasDeFlag };
        if (strong) return { ok: true, evidence: "explicit", strength: 3, hasMulti, hasDeFlag };
        if (hasDeFlag) {
          const evidence = hasMulti || hasDual || hasDe || flagCount === 1 ? "flag+indicator" : "audio-de-flag";
          return { ok: true, evidence, strength: 2, hasMulti, hasDeFlag };
        }
        if (languageFilteredUpstream && upstreamId === "comet" && hasMulti) {
          return { ok: true, evidence: "comet-language-filter+multi", strength: 1, hasMulti, hasDeFlag };
        }
        return { ok: false, evidence: null, strength: 0, hasMulti, hasDeFlag, nonDeFlags };
      }
      function parseWebResolution(raw) {
        const lines = String(raw?.name || "").split("\n").map((l) => l.trim()).filter(Boolean);
        for (let i = lines.length - 1; i >= 0; i--) {
          const q = parseResolution(lines[i]);
          if (q) return q;
        }
        return null;
      }
      function isRealDebridStream(upstreamId, stream) {
        const name = String(stream?.name || "");
        const url = String(stream?.url || "");
        if (!url) return false;
        if (upstreamId === "torrentio") {
          return name.includes("[RD+]") && url.includes("/resolve/realdebrid/");
        }
        if (upstreamId === "mediafusion") {
          return /\bRD\b|🧲\s*RD|RD\s*⚡/i.test(name) && /\/streaming_provider\//.test(url);
        }
        if (upstreamId === "comet") {
          return /\[RD/i.test(name) && /\/playback\//.test(url);
        }
        if (upstreamId === "stremthru") {
          return /\[RD\]/i.test(name) && /\/playback\/|\/_\/strem\/|\/strem\//.test(url);
        }
        return /\bRD\+?\b|\[RD/i.test(name) && /^https?:\/\//.test(url);
      }
      function parseResolution(text) {
        const t = String(text || "").toLowerCase();
        const has = (re) => re.test(t);
        if (has(/(?:^|[^a-z0-9])(?:4320p|8k)(?:[^a-z0-9]|$)/)) return "4k";
        if (has(/(?:^|[^a-z0-9])2160p(?:[^a-z0-9]|$)/)) return "4k";
        if (has(/(?:^|[^a-z0-9])1080p(?:[^a-z0-9]|$)/)) return "1080p";
        if (has(/(?:^|[^a-z0-9])720p(?:[^a-z0-9]|$)/)) return "720p";
        if (has(/(?:^|[^a-z0-9])(?:576p|480p|360p|240p)(?:[^a-z0-9]|$)/)) return "sd";
        if (has(/(?:^|[^a-z0-9])sd(?:[^a-z0-9]|$)/)) return "sd";
        if (has(/(?:^|[^a-z0-9])4k(?:[^a-z0-9]|$)/)) return "4k";
        if (has(/(?:^|[^a-z0-9])uhd(?:[^a-z0-9]|$)/)) return "4k";
        if (has(/(?:^|[^a-z0-9])fhd(?:[^a-z0-9]|$)/)) return "1080p";
        return null;
      }
      function camKind(text) {
        const t = String(text || "").toLowerCase();
        if (/(?:^|[^a-z0-9])(?:hdcam|hqcam|camrip|cam)(?:[^a-z0-9]|$)/.test(t)) return "CAM";
        if (/(?:^|[^a-z0-9])(?:telesync|hdts|ts)(?:[^a-z0-9]|$)/.test(t)) return "TS";
        if (/(?:^|[^a-z0-9])(?:telecine|hdtc|tc)(?:[^a-z0-9]|$)/.test(t)) return "TC";
        if (/(?:^|[^a-z0-9])(?:dvdscr|screener|scr)(?:[^a-z0-9]|$)/.test(t)) return "SCR";
        return null;
      }
      function isCamOrScreener(text) {
        return camKind(text) !== null;
      }
      function parseVideoInfo(text) {
        const t = String(text || "");
        const lower = t.toLowerCase();
        const hasDV = /(?:^|[^a-z0-9])(?:dv|dovi)(?:[^a-z0-9]|$)/.test(lower) || /dolby[ ._-]?vision/.test(lower);
        const hasHDR10plus = /hdr10\+|hdr10plus/.test(lower);
        const hasHDR10 = /hdr10(?!\+)/.test(lower);
        const hasHDR = hasHDR10 || hasHDR10plus || /(?:^|[^a-z0-9])hdr(?:[^a-z0-9]|$)/.test(lower);
        const hasHLG = /(?:^|[^a-z0-9])hlg(?:[^a-z0-9]|$)/.test(lower);
        const hasRemux = /remux/.test(lower);
        const hasBluRay = /blu[ ._-]?ray|bdremux|bdrip|brrip/.test(lower);
        const hasWebDL = /web[ ._-]?dl/.test(lower);
        const hasWebRip = /web[ ._-]?rip/.test(lower);
        const hasHEVC = /(?:^|[^a-z0-9])(?:hevc|x265|h265)(?:[^a-z0-9]|$)/.test(lower);
        const hasAV1 = /(?:^|[^a-z0-9])av1(?:[^a-z0-9]|$)/.test(lower);
        const hasAtmos = /(?:^|[^a-z0-9])atmos(?:[^a-z0-9]|$)/.test(lower);
        const hasTrueHD = /true[ ._-]?hd/.test(lower);
        const hasDTSHD = /dts[ ._-]?hd/.test(lower);
        const hasDTSX = /(?:^|[^a-z0-9])dts[ ._-]?x(?:[^a-z0-9]|$)/.test(lower);
        let source = null;
        if (hasRemux) source = "REMUX";
        else if (hasBluRay) source = "BluRay";
        else if (hasWebDL) source = "WEB-DL";
        else if (hasWebRip) source = "WEBRip";
        return { hasDV, hasHDR10plus, hasHDR10, hasHDR, hasHLG, hasRemux, hasBluRay, hasWebDL, hasWebRip, hasHEVC, hasAV1, hasAtmos, hasTrueHD, hasDTSHD, hasDTSX, source };
      }
      function parseNumber(value) {
        const n = Number(String(value || "").replace(",", "."));
        return Number.isFinite(n) ? n : null;
      }
      function parseSize(text) {
        const s = String(text || "");
        const m = s.match(/(?:💾|📦)\s*([\d.,]+)\s*(TB|GB|MB|KB)/i);
        if (m) {
          const n = parseNumber(m[1]);
          const unit = m[2].toUpperCase();
          const multiplier = unit === "TB" ? 1024 ** 4 : unit === "GB" ? 1024 ** 3 : unit === "MB" ? 1024 ** 2 : 1024;
          return n !== null ? { bytes: Math.round(n * multiplier), label: `${m[1]} ${unit}` } : null;
        }
        return null;
      }
      function formatSizeBytes(bytes) {
        if (!Number.isFinite(bytes) || bytes <= 0) return null;
        if (bytes >= 1024 ** 4) return `${(bytes / 1024 ** 4).toFixed(2)} TB`;
        if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(2)} GB`;
        if (bytes >= 1024 ** 2) return `${Math.round(bytes / 1024 ** 2)} MB`;
        return `${Math.round(bytes / 1024)} KB`;
      }
      function parseStats(stream) {
        const text = [stream.title, stream.description].filter(Boolean).join("\n");
        const seedersMatch = text.match(/(?:👤|▶️)\s*(\d+)/);
        const size = parseSize(text);
        const bytes = size?.bytes ?? (Number.isFinite(stream.behaviorHints?.videoSize) ? stream.behaviorHints.videoSize : null);
        let source = null;
        const m = text.match(/(?:⚙️|🔗|🔎|🔍)\s*([^\n]+)/);
        if (m) source = m[1].trim().split(/\s{2,}/)[0].slice(0, 40);
        return {
          seeders: seedersMatch ? Number(seedersMatch[1]) : null,
          sizeBytes: bytes,
          sizeLabel: size?.label || formatSizeBytes(bytes),
          source
        };
      }
      function torzAudioFlags(description) {
        const lines = String(description || "").split("\n");
        const audioLines = lines.filter((line) => /^\s*(?:🎙️|🌐)/u.test(line) && !/^\s*💬/u.test(line) && /[\u{1F1E6}-\u{1F1FF}]{2}/u.test(line));
        return collectFlags(audioLines.join("\n"));
      }
      function normalizeReleaseName(stream) {
        const filename = stream.behaviorHints?.filename || null;
        if (filename) return filename;
        const desc = String(stream.description || "");
        const descFile = desc.match(/^\s*(?:📄|📁)\s*(.+)$/mu);
        if (descFile) return descFile[1].trim();
        const title = String(stream.title || "");
        const lines = title.split("\n").map((l) => l.trim()).filter(Boolean);
        if (lines.length >= 2) {
          const second = lines[1];
          if (!/^[👤💾⚙️🔗📡🎞️📄🌐🤖🇦-🇿]/u.test(second)) return second;
        }
        return lines[0] || String(stream.name || "").split("\n")[0];
      }
      function dedupeKey(stream, normalized, resolution) {
        const base = normalized.replace(/\.(mkv|mp4|avi|m2ts|ts|mov)$/i, "").toLowerCase().replace(/[^a-z0-9]+/g, "");
        if (stream.infoHash) return `${stream.infoHash}|${resolution || ""}`;
        return base ? base.slice(0, 160) : null;
      }
      var PROVIDER_PRIORITY = { torrentio: 3, comet: 2, stremthru: 2, btdig: 2, mediafusion: 1, webstreamr: 0 };
      function evaluateStream(upstream, raw, config = {}, options = {}) {
        const upstreamId = upstream.id;
        const isHttpFallback = upstream.kind === "http" || upstream.fallbackOnly === true;
        const isMp4Fallback = isHttpFallback && raw.format === "mp4";
        if (!isHttpFallback && !isRealDebridStream(upstreamId, raw)) return { ok: false, reason: "not-real-debrid" };
        if (!raw.url || !/^https?:\/\//.test(raw.url)) return { ok: false, reason: "no-url" };
        const title = String(raw.title || "");
        const description = String(raw.description || "");
        const filename = raw.behaviorHints?.filename || "";
        const flagsText = [raw.name, title, description].filter(Boolean).join("\n");
        const flags = upstreamId === "stremthru" ? torzAudioFlags(description) : collectFlags(flagsText);
        const primaryText = [raw.name, title, description, filename].filter(Boolean).join("\n");
        const techText = [raw.name, title, description, filename].filter(Boolean).join("\n");
        let german = detectGermanAudio(primaryText, flags, {
          upstreamId,
          languageFilteredUpstream: upstream.languageFiltered === true,
          explicitAudioFlags: upstreamId === "stremthru",
          verifiedAudio: raw._deVerifiedAudio === true
        });
        if (!german.ok && options.verifyMulti4k) {
          const normText = normalizeForTokens(stripAccents(String(primaryText || "").toLowerCase()));
          const toks = removeSubtitleOnlyPhrases(normText).split(" ").filter(Boolean);
          const hasFrenchVersion = toks.some((t) => ["vff", "vf2", "vfi", "vfq", "vf", "truefrench", "french"].includes(t));
          if (german.hasMulti && !hasFrenchVersion && parseResolution(techText) === "4k" && !isCamOrScreener(techText)) {
            german = { ok: true, evidence: "multi-unverified", strength: 1, hasMulti: true, hasDeFlag: german.hasDeFlag };
          }
        }
        if (!german.ok) return { ok: false, reason: "not-german-audio" };
        const cam = isHttpFallback ? null : camKind(techText);
        const resolution = isHttpFallback ? parseWebResolution(raw) || parseResolution(techText) : parseResolution(techText);
        const allowed = upstream.allowedResolutions || config.filter?.allowedResolutions || ["4k", "1080p"];
        const resolutionKey = resolution || "unknown";
        const camResolutions = config.filter?.camResolutions || ["720p", "sd", "unknown"];
        const isLowResCam = !!cam && camResolutions.includes(resolutionKey);
        if (!allowed.includes(resolutionKey) && !isLowResCam) return { ok: false, reason: `resolution:${resolutionKey}` };
        const video = parseVideoInfo(techText);
        if (isHttpFallback) video.source = "HLS";
        const stats = parseStats(raw);
        const releaseName = normalizeReleaseName(raw);
        const providerPriority = PROVIDER_PRIORITY[upstreamId] ?? 1;
        let score = 0;
        if (isHttpFallback) {
          score += resolution === "4k" ? 600 : resolution === "1080p" ? 300 : resolution === "720p" ? 120 : 60;
          score += german.strength * 8;
        } else {
          score += resolution === "4k" ? 1e3 : resolution === "1080p" ? 300 : resolution === "720p" ? 120 : 60;
          if (video.hasDV) score += 220;
          else if (video.hasHDR10plus) score += 120;
          else if (video.hasHDR) score += 75;
          if (video.hasRemux) score += 85;
          else if (video.source === "BluRay") score += 50;
          else if (video.source === "WEB-DL") score += 30;
          else if (video.source === "WEBRip") score += 15;
          if (video.hasAtmos) score += 30;
          else if (video.hasTrueHD) score += 15;
          else if (video.hasDTSX) score += 12;
          else if (video.hasDTSHD) score += 10;
          score += german.strength * 12;
          if (stats.seeders) score += Math.min(stats.seeders, 150) * 0.05;
          score += providerPriority;
          if (cam) score -= 700;
          if (stats.sizeBytes && stats.sizeBytes > 70 * 1024 ** 3) score -= 4;
        }
        const tags = [];
        const resLabel = resolution === "4k" ? "4K UHD" : resolution === "1080p" ? "1080p" : resolution === "720p" ? "720p" : resolution === "sd" ? "SD" : cam ? `${cam}` : "Aufl\xF6sung ?";
        tags.push(resLabel);
        if (isHttpFallback) {
          tags.push(isMp4Fallback ? "MP4 / Web" : "HLS / Web");
        } else {
          if (video.hasDV) tags.push("Dolby Vision");
          else if (video.hasHDR10plus) tags.push("HDR10+");
          else if (video.hasHDR) tags.push("HDR");
          if (video.hasDV && (video.hasHDR10plus || video.hasHDR)) tags.push("HDR");
          if (video.hasRemux) tags.push("REMUX");
          else if (video.source === "BluRay") tags.push("BluRay");
          else if (video.source) tags.push(video.source);
          if (video.hasAtmos) tags.push("Atmos");
          else if (video.hasTrueHD) tags.push("TrueHD");
          else if (video.hasDTSX) tags.push("DTS:X");
          else if (video.hasDTSHD) tags.push("DTS-HD");
          if (cam) tags.push(cam);
          if (video.hasHEVC) tags.push("HEVC");
          else if (video.hasAV1) tags.push("AV1");
        }
        const short = [resLabel];
        if (isHttpFallback) {
          short.push(isMp4Fallback ? "MP4" : "HLS");
        } else {
          if (video.hasDV) short.push("DV");
          if (video.hasHDR) short.push(video.hasHDR10plus ? "HDR10+" : "HDR");
          if (cam) short.push(cam);
          if (video.hasRemux) short.push("REMUX");
          else if (video.source === "BluRay") short.push("BluRay");
          else if (video.source === "WEB-DL") short.push("WEB-DL");
          else if (video.source === "WEBRip") short.push("WEBRip");
          if (video.hasAtmos) short.push("Atmos");
        }
        const upstreamLabel = upstream.shortName || upstream.name || upstreamId;
        const name = isHttpFallback ? `\u{1F1E9}\u{1F1EA} WEB | ${short.join(" \xB7 ")} | ${upstreamLabel}` : `\u{1F1E9}\u{1F1EA} RD+ | ${short.join(" \xB7 ")} | ${upstreamLabel}`;
        const displayRelease = releaseName.length > 220 ? `${releaseName.slice(0, 217)}\u2026` : releaseName;
        const germanLabel = german.evidence === "explicit" ? "Deutsch (Audio)" : "Deutsch (Audio, gepr\xFCft)";
        const statsLine = isHttpFallback ? [`\u{1F310} Web-Fallback (kein RD)`, `\u{1F9E9} ${upstreamLabel}`, `\u{1F4E1} ${releaseName.includes("Filmpalast") ? "Filmpalast" : stats.source || "Web-Stream"}`].join(" \xB7 ") : [
          stats.sizeLabel ? `\u{1F4BE} ${stats.sizeLabel}` : null,
          stats.seeders !== null ? `\u{1F464} ${stats.seeders}` : null,
          stats.source ? `\u{1F4E1} ${stats.source}` : null,
          `\u{1F9E9} ${upstreamLabel}`
        ].filter(Boolean).join(" \xB7 ");
        const titleLines = [
          `\u{1F39E}\uFE0F ${tags.join(" \xB7 ")}`,
          `\u{1F4C4} ${displayRelease}`,
          statsLine,
          isHttpFallback ? `\u{1F1E9}\u{1F1EA} ${germanLabel} \xB7 \u{1F310} Web-Fallback (kein Real-Debrid) \xB7 \u{1F512} NordLynx` : `\u{1F1E9}\u{1F1EA} ${germanLabel} \xB7 \u26A1 Real-Debrid \xB7 \u{1F512} NordLynx`
        ];
        let overall = `deutsch-ultra|${isHttpFallback ? "web" : "rd"}|${resolution || "unknown"}|${isHttpFallback ? isMp4Fallback ? "mp4" : "hls" : video.hasDV ? "dv" : video.hasHDR ? "hdr" : "sdr"}`;
        if (cam && !isHttpFallback) overall += `|${cam.toLowerCase()}`;
        const behaviorHints = {
          ...raw.behaviorHints || {},
          bingeGroup: overall
        };
        if (stats.sizeBytes) behaviorHints.videoSize = stats.sizeBytes;
        const result = {
          name: name.slice(0, 80),
          title: titleLines.join("\n"),
          url: raw.url,
          behaviorHints
        };
        if (raw.infoHash) result.infoHash = raw.infoHash;
        return {
          ok: true,
          stream: result,
          meta: {
            upstreamId,
            resolution: resolutionKey,
            hasDV: video.hasDV,
            hasHDR: video.hasHDR,
            hasAtmos: video.hasAtmos,
            hasRemux: video.hasRemux,
            isHttpFallback,
            cam,
            germanEvidence: german.evidence,
            germanStrength: german.strength,
            score,
            releaseName,
            flags: [...flags],
            providerPriority,
            stats
          },
          dedupeKey: dedupeKey(raw, releaseName, resolutionKey)
        };
      }
      function buildStreams(upstreams, responses, config) {
        const accepted = [];
        const diagnostics = { upstreams: {}, rejected: {}, totalRaw: 0, totalAccepted: 0 };
        for (const upstream of upstreams) {
          const response = responses[upstream.id];
          const rawStreams = Array.isArray(response?.streams) ? response.streams : [];
          diagnostics.totalRaw += rawStreams.length;
          let kept = 0;
          const reasonCounts = {};
          for (const raw of rawStreams) {
            const evaluated = evaluateStream(upstream, raw, config);
            if (!evaluated.ok) {
              reasonCounts[evaluated.reason] = (reasonCounts[evaluated.reason] || 0) + 1;
              diagnostics.rejected[evaluated.reason] = (diagnostics.rejected[evaluated.reason] || 0) + 1;
              continue;
            }
            kept++;
            accepted.push(evaluated);
          }
          diagnostics.upstreams[upstream.id] = { raw: rawStreams.length, kept, rejected: reasonCounts, latencyMs: response?.latencyMs ?? null, error: response?.error || null };
        }
        const byKey = /* @__PURE__ */ new Map();
        const withoutKey = [];
        for (const item of accepted) {
          if (!item.dedupeKey) {
            withoutKey.push(item);
            continue;
          }
          const existing = byKey.get(item.dedupeKey);
          if (!existing || item.meta.score > existing.meta.score) byKey.set(item.dedupeKey, item);
        }
        const unique = [...byKey.values(), ...withoutKey];
        unique.sort((a, b) => b.meta.score - a.meta.score || a.meta.releaseName.localeCompare(b.meta.releaseName));
        const maxResults = Math.max(1, Number(config.filter?.maxResults || 60));
        const final = unique.slice(0, maxResults);
        diagnostics.totalAccepted = final.length;
        diagnostics.totalUnique = unique.length;
        return { streams: final.map((x) => x.stream), diagnostics, items: final };
      }
      module.exports = {
        DE_FLAG,
        detectGermanAudio,
        isRealDebridStream,
        parseResolution,
        parseWebResolution,
        parseVideoInfo,
        parseStats,
        evaluateStream,
        buildStreams,
        collectFlags,
        normalizeForTokens,
        _internal: { stripAccents, removeSubtitleOnlyPhrases, normalizeReleaseName }
      };
    }
  });

  // addon/web-resolvers.js
  var require_web_resolvers = __commonJS({
    "addon/web-resolvers.js"(exports, module) {
      "use strict";
      var crypto = __require("node:crypto");
      var { spawnSync } = __require("node:child_process");
      var fs = __require("node:fs");
      var path = __require("node:path");
      var UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
      var DEFAULT_TIMEOUT = 14e3;
      var DIRECT_WEB = {
        tt21357150: {
          title: "Avengers: Doomsday",
          filmpalastUrl: "https://filmpalast.to/stream/avengers-doomsday",
          kinoGerUrl: "https://kinoger.to/stream/21828-avengers-doomsday-2026.html",
          staticExtrasFromManual: /gxplayer\.xyz|megakino/i
        }
      };
      function rawStream(url, quality, releaseLabel, proxyHeaders, hostName) {
        return {
          url,
          name: `WebStreamrMBG
\u{1F1E9}\u{1F1EA}
${quality}`,
          title: releaseLabel,
          behaviorHints: {
            notWebReady: true,
            proxyHeaders: { request: proxyHeaders },
            bingeGroup: `deutsch-ultra-web-${hostName.toLowerCase().replace(/[^a-z0-9]+/g, "-")}`
          }
        };
      }
      function qualityFromDimensions(width, height) {
        if (width >= 3200 || height >= 1800) return "4K";
        if (width >= 1900 || height >= 1e3) return "1080p";
        if (width >= 1200) return "720p";
        return "SD";
      }
      async function fetchWithTimeout(url, options = {}, timeoutMs = DEFAULT_TIMEOUT) {
        return fetch(url, { ...options, redirect: options.redirect || "follow", signal: AbortSignal.timeout(timeoutMs) });
      }
      function curlText(url, { referer, headers = {}, timeoutSec = 20 } = {}) {
        const marker = "\n__CURL_STATUS__";
        const curl = "C:\\Windows\\System32\\curl.exe";
        const args = ["-sS", "-L", "--max-time", String(timeoutSec), "-A", UA, "-w", `${marker}%{http_code}`, ...referer ? ["-e", referer] : []];
        for (const [k, v] of Object.entries(headers)) args.push("-H", `${k}: ${v}`);
        args.push(url);
        const res = spawnSync(curl, args, { encoding: "utf8", timeout: (timeoutSec + 6) * 1e3, maxBuffer: 24 * 1024 * 1024, windowsHide: true });
        const out = res.stdout || "";
        const idx = out.lastIndexOf(marker);
        if (idx < 0) return { ok: false, status: 0, body: out, error: res.stderr || "curl failed" };
        const status = Number(out.slice(idx + marker.length).trim()) || 0;
        return { ok: status >= 200 && status < 300, status, body: out.slice(0, idx), error: status ? null : res.stderr || `HTTP ${status}` };
      }
      function curlProbe(url, { referer, range = "0-1023" } = {}) {
        const curl = "C:\\Windows\\System32\\curl.exe";
        const args = ["-sS", "-L", "--max-time", "20", "-A", UA, "-r", range, "-o", "NUL", "-w", "%{http_code}|%{content_type}", ...referer ? ["-e", referer] : [], url];
        const res = spawnSync(curl, args, { encoding: "utf8", timeout: 26e3, windowsHide: true });
        const [statusRaw, ctRaw] = String(res.stdout || "0|").split("|");
        const status = Number(statusRaw) || 0;
        return { ok: (status === 200 || status === 206) && /video|octet-stream|mp4/i.test(ctRaw || ""), status, contentType: (ctRaw || "").trim() };
      }
      function parseFilmpalastHosts(html) {
        const blocks = String(html || "").split("currentStreamLinks").slice(1);
        const hosts = [];
        for (const b of blocks) {
          const name = (b.match(/class="hostName"[^>]*>([^<]+)/) || [])[1]?.trim() || "Filmpalast";
          const urls = [...b.matchAll(/(?:data-player-url|href)="(https?:\/\/[^"]+)"/g)].map((m) => m[1]).filter((u) => !u.includes("filmpalast.to"));
          for (const url of [...new Set(urls)]) hosts.push({ name, url });
        }
        return hosts;
      }
      function decodeHtml(value) {
        return String(value || "").replace(/&amp;/g, "&").replace(/&quot;/g, '"').replace(/&#0?39;|&#x27;/g, "'").replace(/&lt;/g, "<").replace(/&gt;/g, ">");
      }
      async function resolveFirestream(host, pageUrl) {
        const pageRes = await fetchWithTimeout(host.url, { headers: { "User-Agent": UA, Accept: "text/html,application/xhtml+xml" } }, 16e3);
        if (!pageRes.ok) throw new Error(`FireStream page HTTP ${pageRes.status}`);
        const html = await pageRes.text();
        const finalUrl = pageRes.url;
        const base = new URL(finalUrl).origin;
        const id = new URL(finalUrl).pathname.split("/").filter(Boolean).pop();
        const blob = (html.match(/id="token-blob"[^>]*>([^<]+)/) || [])[1];
        if (!blob) throw new Error("FireStream token-blob missing");
        const cookies = pageRes.headers.getSetCookie ? pageRes.headers.getSetCookie() : [];
        const cookieHeader = cookies.map((c) => c.split(";")[0]).join("; ");
        const requestHeaders = { "User-Agent": UA, Referer: finalUrl, Origin: base, ...cookieHeader ? { Cookie: cookieHeader } : {} };
        const resolveRes = await fetchWithTimeout(`${base}/api/videos/${encodeURIComponent(id)}/resolve`, {
          method: "POST",
          headers: { "Content-Type": "application/json", ...requestHeaders },
          body: JSON.stringify({ blob })
        }, 14e3);
        if (!resolveRes.ok) throw new Error(`FireStream resolve HTTP ${resolveRes.status}`);
        const resolved = await resolveRes.json();
        if (!resolved.signedVideoUrl) throw new Error("FireStream signedVideoUrl missing");
        const hlsUrl = new URL(resolved.signedVideoUrl, base).toString();
        let quality = "1080p";
        try {
          const masterRes = await fetchWithTimeout(hlsUrl, { headers: requestHeaders }, 12e3);
          const master = await masterRes.text();
          if (!masterRes.ok || !master.includes("#EXTM3U")) throw new Error(`HTTP ${masterRes.status}`);
          let bestW = 0, bestH = 0;
          for (const m of master.matchAll(/RESOLUTION=(\d+)x(\d+)/gi)) {
            const w = Number(m[1]), h = Number(m[2]);
            if (w > bestW) {
              bestW = w;
              bestH = h;
            }
          }
          if (bestW) quality = qualityFromDimensions(bestW, bestH);
        } catch (e) {
          throw new Error(`FireStream master failed: ${e.message}`);
        }
        const label = quality === "1080p" ? "FireStream HD (1080p)" : `FireStream HD (${quality})`;
        return rawStream(hlsUrl, quality, `${label} \xB7 Filmpalast`, requestHeaders, "firestream");
      }
      async function resolveVidara(host, pageUrl, sourceLabel = "Filmpalast") {
        const embedUrl = host.url;
        const filecode = new URL(embedUrl).pathname.split("/").filter(Boolean).pop();
        const base = new URL(embedUrl).origin;
        const headers = { "Content-Type": "application/json", "User-Agent": UA, Origin: base, Referer: embedUrl };
        const apiRes = await fetchWithTimeout(`${base}/api/stream`, {
          method: "POST",
          headers,
          body: JSON.stringify({ filecode, device: "web", codecs: ["avc1.640028", "mp4a.40.2"] })
        }, 12e3);
        if (!apiRes.ok) throw new Error(`Vidara API HTTP ${apiRes.status}`);
        const data = await apiRes.json();
        if (!data.streaming_url) throw new Error("Vidara streaming_url missing");
        const requestHeaders = { "User-Agent": UA, Origin: base, Referer: `${base}/` };
        let quality = "720p";
        try {
          const masterRes = await fetchWithTimeout(data.streaming_url, { headers: requestHeaders }, 1e4);
          const master = await masterRes.text();
          let bestW = 0, bestH = 0;
          for (const m of master.matchAll(/RESOLUTION=(\d+)x(\d+)/gi)) {
            const w = Number(m[1]), h = Number(m[2]);
            if (w > bestW) {
              bestW = w;
              bestH = h;
            }
          }
          if (bestW) quality = qualityFromDimensions(bestW, bestH);
        } catch {
        }
        const label = `Vidara (${quality}) \xB7 ${sourceLabel}`;
        return rawStream(data.streaming_url, quality, label, requestHeaders, "vidara");
      }
      function loadManualExtras(id, pattern) {
        try {
          const fs2 = __require("node:fs");
          const path2 = __require("node:path");
          const manual = JSON.parse(fs2.readFileSync(path2.join(__dirname, "manual-streams.json"), "utf8"));
          const list = Array.isArray(manual[id]) ? manual[id] : [];
          return pattern ? list.filter((s) => pattern.test(s.url || "")) : list;
        } catch {
          return [];
        }
      }
      async function resolveFilmpalastHosts(pageUrl) {
        const errors = [];
        let hosts = [];
        try {
          const pageRes = await fetchWithTimeout(pageUrl, { headers: { "User-Agent": UA, Accept: "text/html,application/xhtml+xml", Referer: "https://filmpalast.to/" } }, 14e3);
          if (!pageRes.ok) throw new Error(`Filmpalast page HTTP ${pageRes.status}`);
          hosts = parseFilmpalastHosts(await pageRes.text());
        } catch (e) {
          errors.push(`filmpalast-page: ${e.message}`);
        }
        const streams = [];
        await Promise.all(hosts.map(async (host) => {
          try {
            if (/firestream\./i.test(host.url)) {
              const s = await resolveFirestream(host, pageUrl);
              if (s) streams.push(s);
            } else if (/vidaraa?\.|odysseusa\./i.test(host.url)) {
              const s = await resolveVidara(host, pageUrl);
              if (s) streams.push(s);
            } else if (/voe\.|kinoger\.ru/i.test(host.url)) {
              const s = await resolveVoe(host.url, pageUrl, "Filmpalast");
              if (s) streams.push(s);
            } else if (/vidsonic/i.test(host.url)) {
              const s = await resolveVidsonic(host.url, pageUrl, "Filmpalast");
              if (s) streams.push(s);
            } else if (/watch\.gxplayer\.xyz|bullstream|mp4player/i.test(host.url)) {
              const s = await resolveStreamEmbed(host.url, pageUrl, "Filmpalast");
              if (s) streams.push(s);
            }
          } catch (e) {
            errors.push(`${host.name}: ${e.message}`);
          }
        }));
        return { streams, errors, hostCount: hosts.length };
      }
      function titleTokens(name) {
        const stop = /* @__PURE__ */ new Set(["the", "a", "an", "der", "die", "das", "of", "and", "und", "ein", "eine", "einer", "to", "on", "for", "mit", "aus", "von", "am", "at", "is", "ich", "my", "mein", "meine", "in", "im"]);
        return String(name || "").toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/[^a-z0-9]+/g, " ").split(" ").filter((t) => t.length > 1 && !stop.has(t));
      }
      async function autocompleteFilmpalast(query) {
        try {
          const res = await fetchWithTimeout("https://filmpalast.to/autocomplete.php", {
            method: "POST",
            headers: { "Content-Type": "application/x-www-form-urlencoded", "User-Agent": UA, "X-Requested-With": "XMLHttpRequest", Referer: "https://filmpalast.to/", Accept: "application/json" },
            body: "term=" + encodeURIComponent(query)
          }, 1e4);
          if (!res.ok) return [];
          const data = await res.json();
          return Array.isArray(data.movies) ? data.movies : [];
        } catch {
          return [];
        }
      }
      async function findFilmpalastPage(type, id) {
        const idParts = String(id || "").split(":");
        const imdbId = idParts[0];
        const season = Number(idParts[1]) || 0;
        const episode = Number(idParts[2]) || 1;
        let meta = null;
        try {
          const metaId = type === "series" ? imdbId : id;
          const metaRes = await fetchWithTimeout(`https://v3-cinemeta.strem.io/meta/${type}/${encodeURIComponent(metaId)}.json`, { headers: { Accept: "application/json", "User-Agent": UA } }, 8e3);
          if (metaRes.ok) meta = (await metaRes.json()).meta;
        } catch {
          return null;
        }
        if (!meta?.name) return null;
        if (type === "series") {
          if (!season) return null;
          const epTag = `s${String(season).padStart(2, "0")}e${String(episode).padStart(2, "0")}`;
          const names = [...new Set([meta.name, meta.original_name, meta.originalName].filter(Boolean))];
          for (const name2 of names) {
            const query = `${name2} S${String(season).padStart(2, "0")}E${String(episode).padStart(2, "0")}`;
            try {
              const res = await fetchWithTimeout(`https://filmpalast.to/search/title/${encodeURIComponent(query)}`, { headers: { "User-Agent": UA, Accept: "text/html,application/xhtml+xml", Referer: "https://filmpalast.to/" } }, 14e3);
              if (!res.ok) continue;
              const html = await res.text();
              const links = [];
              for (const m of html.matchAll(/<a[^>]+href="([^"]*\/stream\/[^"]+)"[^>]*>([\s\S]{0,240}?)<\/a>/g)) {
                let href = m[1].trim();
                if (href.startsWith("//")) href = "https:" + href;
                let url;
                try {
                  url = new URL(href, "https://filmpalast.to");
                } catch {
                  continue;
                }
                if (!/filmpalast\.to$/i.test(url.hostname) || !/\/stream\//.test(url.pathname)) continue;
                const label = decodeHtml(m[2].replace(/<[^>]+>/g, " ")).replace(/\s+/g, " ").trim();
                const titleAttr = decodeHtml((m[0].match(/title="([^"]*)"/) || [])[1] || "");
                const hay = `${url.pathname} ${label} ${titleAttr}`.toLowerCase();
                if (hay.includes(epTag)) links.push(url.toString());
              }
              if (links.length) return [...new Set(links)][0];
            } catch {
            }
          }
          return null;
        }
        if (type !== "movie") return null;
        const name = meta.name;
        const year = Number(String(meta.year || meta.releaseInfo || "").slice(0, 4)) || null;
        const fullTokens = titleTokens(name);
        const baseTokens = titleTokens(name.includes(":") ? name.split(":")[0] : name);
        if (!fullTokens.length) return null;
        const queries = [];
        if (name.includes(":")) {
          queries.push(name);
          queries.push(name.split(":")[0].trim());
        } else queries.push(name);
        if (fullTokens.length > 2) queries.push(fullTokens.slice(0, 2).join(" "));
        const candidates = /* @__PURE__ */ new Map();
        for (const query of [...new Set(queries)]) {
          const movies = await autocompleteFilmpalast(query);
          for (const movie of movies) {
            if (String(movie.type || "movie") !== "movie" || !movie.url) continue;
            const title = String(movie.title || "");
            const movieYear = Number(movie.year_num || movie.year) || null;
            const mt = titleTokens(title);
            const allBase = baseTokens.length > 0 && baseTokens.every((t) => mt.includes(t) || title.toLowerCase().includes(t));
            const allFull = fullTokens.every((t) => mt.includes(t) || title.toLowerCase().includes(t));
            let score = 0;
            if (year && movieYear === year && allBase) score = 20 + (allFull ? 6 : 0) + (mt.length === baseTokens.length ? 2 : 0);
            else if (allFull) score = 10 + (year && movieYear === year ? 6 : 0) + (year && movieYear && movieYear !== year ? -4 : 0);
            else if (year && movieYear === year && baseTokens.length === 1 && mt.includes(baseTokens[0])) score = 8;
            else continue;
            if (/english/i.test(title) && !/\benglish\b/i.test(name)) score -= 3;
            if (score <= 0) continue;
            const pageUrl = new URL(movie.url, "https://filmpalast.to").toString();
            const existing = candidates.get(pageUrl);
            if (!existing || score > existing.score) candidates.set(pageUrl, { score, title, year: movieYear });
          }
          if ([...candidates.values()].some((c) => c.score >= 20)) break;
        }
        if (!candidates.size) return null;
        return [...candidates.entries()].sort((a, b) => b[1].score - a[1].score || a[1].title.length - b[1].title.length)[0][0];
      }
      var KINOGER_SITEMAP = { at: 0, entries: [] };
      async function getKinoGerSitemapEntries() {
        if (KINOGER_SITEMAP.entries.length && Date.now() - KINOGER_SITEMAP.at < 6 * 60 * 60 * 1e3) return KINOGER_SITEMAP.entries;
        let xml = "";
        try {
          const res = await fetchWithTimeout("https://kinoger.to/sitemap.xml", { headers: { "User-Agent": UA, Accept: "application/xml,text/xml,*/*" } }, 18e3);
          if (res.ok) xml = await res.text();
        } catch {
        }
        if (!xml.includes("<loc>")) {
          const c = curlText("https://kinoger.to/sitemap.xml", { timeoutSec: 25 });
          if (c.ok) xml = c.body;
        }
        const entries = [...xml.matchAll(/<loc>\s*([^<]+?)\s*<\/loc>/g)].map((m) => m[1]).filter((u) => /\/stream\//.test(u));
        if (entries.length) {
          KINOGER_SITEMAP.entries = entries;
          KINOGER_SITEMAP.at = Date.now();
        }
        return KINOGER_SITEMAP.entries;
      }
      async function findKinoGerPage(type, id) {
        const idParts = String(id || "").split(":");
        const imdbId = idParts[0];
        const season = Number(idParts[1]) || 0;
        let meta = null;
        try {
          const metaId = type === "series" ? imdbId : id;
          const res = await fetchWithTimeout(`https://v3-cinemeta.strem.io/meta/${type}/${encodeURIComponent(metaId)}.json`, { headers: { Accept: "application/json", "User-Agent": UA } }, 8e3);
          if (res.ok) meta = (await res.json()).meta;
        } catch {
          return null;
        }
        if (!meta?.name) return null;
        const year = Number(String(meta.year || meta.releaseInfo || "").slice(0, 4)) || null;
        const fullTokens = titleTokens(meta.name);
        const baseTokens = titleTokens(meta.name.includes(":") ? meta.name.split(":")[0] : meta.name);
        if (!baseTokens.length) return null;
        const entries = await getKinoGerSitemapEntries();
        const candidates = [];
        for (const url of entries) {
          let slug;
          try {
            slug = decodeURIComponent(new URL(url).pathname.split("/").filter(Boolean).pop() || "").replace(/\.html?$/i, "").toLowerCase();
          } catch {
            continue;
          }
          if (!slug) continue;
          const slugTokens = slug.split("-");
          const allBase = baseTokens.every((t) => slugTokens.includes(t) || slug.includes(t));
          const allFull = fullTokens.every((t) => slugTokens.includes(t) || slug.includes(t));
          const yearMatch = !!year && slugTokens.includes(String(year));
          let score = 0;
          if (yearMatch && allBase) score = 20 + (allFull ? 6 : 0) + (slugTokens.length <= baseTokens.length + 3 ? 2 : 0);
          else if (allFull) score = 10 + (yearMatch ? 6 : 0) + (year && !yearMatch ? -4 : 0);
          else continue;
          if (type === "series") {
            const mSeason = slug.match(/(?:staffel|season)-(\d+)/);
            if (mSeason) score += season && Number(mSeason[1]) === season ? 8 : season && Number(mSeason[1]) !== season ? -8 : 0;
            else if (season > 1) score -= 3;
          }
          if (/english/i.test(slug) && !/\benglish\b/i.test(meta.name)) score -= 3;
          if (score <= 0) continue;
          candidates.push({ slug, url: `https://kinoger.to/stream/${slug}.html`, score });
        }
        if (!candidates.length) return null;
        candidates.sort((a, b) => b.score - a.score || a.slug.length - b.slug.length);
        return candidates[0].url;
      }
      async function resolveDoodstream(embedUrl, referer, sourceLabel = "KinoGer") {
        let page = curlText(embedUrl, { referer, timeoutSec: 20, headers: { Accept: "text/html,application/xhtml+xml", "Accept-Language": "de-DE,de;q=0.9,en;q=0.8" } });
        if (page.ok && !/\/pass_md5\//.test(page.body)) {
          page = curlText(embedUrl, { referer, timeoutSec: 20, headers: { Accept: "text/html,application/xhtml+xml", "Accept-Language": "de-DE,de;q=0.9,en;q=0.8" } });
        }
        if (!page.ok) throw new Error(`Dood page HTTP ${page.status}`);
        const html = page.body;
        const title = (html.match(/<title>([^<]+)/) || [])[1]?.replace(/ - DoodStream$/i, "").trim() || "DoodStream";
        let finalUrl = null;
        let probe = null;
        let via = "embed";
        const passPath = (html.match(/\/pass_md5\/[^"'\s)]+/) || [])[0];
        const videoId = new URL(embedUrl).pathname.split("/").filter(Boolean).pop() || "";
        if (passPath) {
          const token = passPath.split("/").filter(Boolean).pop() || (html.match(/\?token=([a-z0-9]+)/i) || [])[1];
          if (!token) throw new Error("Dood token missing");
          const origin = new URL(embedUrl).origin;
          const pass = curlText(origin + passPath, { referer: embedUrl, timeoutSec: 20, headers: { "X-Requested-With": "XMLHttpRequest", Accept: "*/*" } });
          if (!pass.ok) throw new Error(`Dood pass HTTP ${pass.status}`);
          const prefix = pass.body.trim();
          if (!/^https?:\/\//.test(prefix)) throw new Error(`Dood pass unexpected: ${prefix.slice(0, 40)}`);
          const chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
          let rand = "";
          for (let i = 0; i < 10; i++) rand += chars[Math.floor(Math.random() * chars.length)];
          finalUrl = prefix + rand + "?token=" + token + "&expiry=" + Date.now();
          probe = curlProbe(finalUrl, { referer: embedUrl });
          if (!probe.ok) finalUrl = null;
        }
        if (!finalUrl && videoId) {
          try {
            const dUrl = `https://playmogo.com/d/${encodeURIComponent(videoId)}`;
            const dlPage = curlText(dUrl, { referer: "https://playmogo.com/", timeoutSec: 22, headers: { Accept: "text/html,application/xhtml+xml", "Accept-Language": "de-DE,de;q=0.9,en;q=0.8" } });
            const dlPath = (dlPage.ok ? dlPage.body.match(/href="(\/download\/[^"]+)"/) : null)?.[1]?.replace(/&amp;/g, "&");
            if (dlPath) {
              const step2 = curlText("https://playmogo.com" + dlPath, { referer: dUrl, timeoutSec: 22, headers: { Accept: "text/html,application/xhtml+xml" } });
              const fm = step2.ok ? step2.body.match(/href="(https:\/\/[^"]+?\.(?:mp4|mkv)[^"]*)"/i) : null;
              if (fm) {
                const candidate = fm[1].replace(/&amp;/g, "&");
                const p2 = curlProbe(candidate, { referer: dUrl });
                if (p2.ok) {
                  finalUrl = candidate;
                  probe = p2;
                  via = "download";
                }
              }
            }
          } catch {
          }
        }
        if (!finalUrl || !probe?.ok) throw new Error("Dood pass_md5 missing");
        let quality = "SD";
        const qtext = `${title} ${finalUrl}`;
        const qm = qtext.match(/(?:^|[^0-9])(2160p|1080p|720p|576p|480p|360p)(?:[^0-9]|$)/i);
        if (qm) quality = qm[1].toLowerCase() === "2160p" ? "4K" : qm[1].toLowerCase();
        const hostLabel = new URL(embedUrl).hostname.replace(/^www\./, "");
        const raw = {
          url: finalUrl,
          name: `WebStreamrMBG
\u{1F1E9}\u{1F1EA}
${quality}`,
          title: `${sourceLabel} \xB7 ${hostLabel} (${quality}) \xB7 ${title}`,
          format: "mp4",
          behaviorHints: {
            notWebReady: false,
            // Dood's CDN answers without a redirect only when the embed page is sent
            // as Referer; route through the local MP4 proxy so the header is present.
            proxyHeaders: { request: { "User-Agent": UA, Referer: embedUrl } },
            bingeGroup: `deutsch-ultra-web-dood-${quality}`
          }
        };
        return raw;
      }
      function decodeVoePayload(encoded) {
        let txt = "";
        for (const ch of String(encoded || "")) {
          let x = ch.charCodeAt(0);
          if (x > 64 && x < 91) x = ((x - 52) % 26 + 26) % 26 + 65;
          else if (x > 96 && x < 123) x = ((x - 84) % 26 + 26) % 26 + 97;
          txt += String.fromCharCode(x);
        }
        const b1 = Buffer.from(txt.replace(/[^A-Za-z0-9+/=]/g, ""), "base64").toString("utf8");
        const shifted = [...b1].map((c) => String.fromCharCode(c.charCodeAt(0) - 3)).join("");
        const reversed = shifted.split("").reverse().join("");
        return JSON.parse(Buffer.from(reversed, "base64").toString("utf8"));
      }
      async function resolveVoe(embedUrl, referer, sourceLabel = "Filmpalast") {
        let current = new URL(embedUrl).toString();
        let html = "";
        let finalUrl = current;
        for (let hop = 0; hop < 4; hop++) {
          const c = curlText(current, { referer: referer || void 0, timeoutSec: 22, headers: { Accept: "text/html,application/xhtml+xml", "Accept-Language": "de-DE,de;q=0.9,en;q=0.8" } });
          if (!c.ok) {
            if (c.status === 404 && !/\/e\//.test(new URL(current).pathname)) {
              const u = new URL(current);
              u.pathname = "/e" + u.pathname;
              current = u.toString();
              continue;
            }
            throw new Error(`VOE page HTTP ${c.status}`);
          }
          html = c.body;
          finalUrl = current;
          const rm = html.match(/window\.location\.href\s*=\s*['"]([^'"]+)['"]/);
          if (rm && rm[1]) {
            const next = new URL(rm[1], current).toString();
            if (next !== current) {
              current = next;
              continue;
            }
          }
          break;
        }
        const payload = html.match(/type=["']application\/json["'][^>]*>\s*\["([^"]+)"\]\s*<\/script>/);
        if (!payload) {
          if (/An error occurred during encoding|Video not found|404/i.test(html)) throw new Error("VOE video missing");
          throw new Error("VOE payload missing");
        }
        const data = decodeVoePayload(payload[1]);
        const sourceUrl = data.source;
        if (!sourceUrl || !/^https?:\/\//.test(sourceUrl)) throw new Error("VOE source missing");
        const title = String(data.title || (html.match(/<meta name="description" content="Watch ([^"]+?) at VOE"/) || [])[1] || "VOE").trim();
        const origin = new URL(finalUrl).origin;
        const requestHeaders = { "User-Agent": UA, Referer: finalUrl, Origin: origin, Accept: "*/*" };
        let quality = null;
        const titleQ = title.match(/(?:^|[^0-9])(2160p|1080p|720p|576p|480p|360p)(?:[^0-9]|$)/i);
        if (titleQ) quality = titleQ[1].toLowerCase() === "2160p" ? "4K" : titleQ[1].toLowerCase();
        try {
          const masterRes = await fetchWithTimeout(sourceUrl, { headers: requestHeaders }, 12e3);
          const master = await masterRes.text();
          let bestW = 0, bestH = 0;
          for (const m of master.matchAll(/RESOLUTION=(\d+)x(\d+)/gi)) {
            const w = Number(m[1]), h = Number(m[2]);
            if (w > bestW) {
              bestW = w;
              bestH = h;
            }
          }
          if (bestW) quality = qualityFromDimensions(bestW, bestH);
        } catch {
        }
        if (!quality) {
          const pageQ = html.match(/<b>(2160|1080|720|576|480)p<\/b>/i);
          quality = pageQ ? `${pageQ[1]}p` : "720p";
        }
        const displayTitle = /^[A-Za-z0-9._-]{28,}$/.test(title) && !/\s/.test(title) ? "" : title.slice(0, 90);
        const label = `VOE (${quality}) \xB7 ${sourceLabel}${displayTitle ? ` \xB7 ${displayTitle}` : ""}`;
        const stream = rawStream(sourceUrl, quality, label, requestHeaders, "voe");
        if (/\.mp4(?:\?|$)/i.test(sourceUrl) && !/\.m3u8(?:\?|$)/i.test(sourceUrl)) {
          stream.format = "mp4";
          stream.behaviorHints.notWebReady = false;
        }
        return stream;
      }
      function decodeVidsonicHex(hexString) {
        const joined = String(hexString || "").split("|").join("");
        let decoded = "";
        for (let i = 0; i < joined.length; i += 2) decoded += String.fromCharCode(parseInt(joined.substring(i, i + 2), 16));
        return decoded.split("").reverse().join("");
      }
      async function resolveVidsonic(embedUrl, referer, sourceLabel = "Filmpalast") {
        let html = "";
        let finalUrl = embedUrl;
        try {
          const res = await fetchWithTimeout(embedUrl, { headers: { "User-Agent": UA, Referer: referer || embedUrl, Accept: "text/html,application/xhtml+xml" } }, 14e3);
          if (!res.ok) throw new Error(`Vidsonic HTTP ${res.status}`);
          html = await res.text();
          finalUrl = res.url || embedUrl;
        } catch (e) {
          const c = curlText(embedUrl, { referer: referer || embedUrl, timeoutSec: 20, headers: { Accept: "text/html,application/xhtml+xml" } });
          if (!c.ok) throw e;
          html = c.body;
        }
        const hm = html.match(/const _0x1\s*=\s*'([^']+)'/);
        if (!hm) throw new Error("Vidsonic hex missing");
        const sourceUrl = decodeVidsonicHex(hm[1]);
        if (!/^https?:\/\//.test(sourceUrl)) throw new Error("Vidsonic URL invalid");
        const title = decodeHtml((html.match(/<title>([^<]+)/) || [])[1] || "Vidsonic").replace(/\.(?:mkv|mp4)$/i, "");
        const origin = new URL(finalUrl).origin;
        const requestHeaders = { "User-Agent": UA, Origin: origin, Referer: finalUrl, Accept: "*/*" };
        let quality = "720p";
        try {
          const masterRes = await fetchWithTimeout(sourceUrl, { headers: requestHeaders }, 1e4);
          const master = await masterRes.text();
          let bestW = 0, bestH = 0;
          for (const m of master.matchAll(/RESOLUTION=(\d+)x(\d+)/gi)) {
            const w = Number(m[1]), h = Number(m[2]);
            if (w > bestW) {
              bestW = w;
              bestH = h;
            }
          }
          if (bestW) quality = qualityFromDimensions(bestW, bestH);
        } catch {
        }
        return rawStream(sourceUrl, quality, `Vidsonic (${quality}) \xB7 ${sourceLabel}${title ? ` \xB7 ${title.slice(0, 80)}` : ""}`, requestHeaders, "vidsonic");
      }
      async function resolveFsst(embedUrl, referer, sourceLabel = "KinoGer") {
        const res = await fetchWithTimeout(embedUrl, { headers: { "User-Agent": UA, Referer: referer || embedUrl, Accept: "text/html,application/xhtml+xml" } }, 16e3);
        if (!res.ok) throw new Error(`Fsst HTTP ${res.status}`);
        const html = await res.text();
        const finalUrl = res.url || embedUrl;
        const cookies = res.headers.getSetCookie ? res.headers.getSetCookie() : [];
        const cookieHeader = cookies.map((c) => c.split(";")[0]).join("; ");
        let title = decodeHtml((html.match(/<title>([^<]+)/) || [])[1] || "Fsst").trim();
        title = title.replace(/\.(?:mkv|mp4)$/i, "");
        const candidates = [];
        for (const fm of html.matchAll(/file:"([^"]+)"/g)) {
          for (const m of fm[1].matchAll(/\[(\d{3,4})p\](https?:\/\/[^,\s"]+)/g)) candidates.push({ height: Number(m[1]), url: m[2] });
        }
        if (!candidates.length) throw new Error("Fsst file URL missing");
        const seenUrls = /* @__PURE__ */ new Set();
        const unique = candidates.filter((c) => !seenUrls.has(c.url) && seenUrls.add(c.url)).sort((a, b) => b.height - a.height);
        const best = unique[0];
        const quality = best.height >= 2160 ? "4K" : best.height >= 1080 ? "1080p" : best.height >= 720 ? "720p" : "SD";
        const requestHeaders = { "User-Agent": UA, Referer: finalUrl, ...cookieHeader ? { Cookie: cookieHeader } : {} };
        const probe = await fetchWithTimeout(best.url, { headers: { ...requestHeaders, Range: "bytes=0-2047", Accept: "*/*" } }, 14e3);
        const ct = probe.headers.get("content-type") || "";
        try {
          await probe.body?.cancel();
        } catch {
        }
        if (!(probe.status === 200 || probe.status === 206) || !/video|octet-stream/i.test(ct)) throw new Error(`Fsst probe HTTP ${probe.status}`);
        const stream = rawStream(best.url, quality, `Fsst (${quality}) \xB7 ${sourceLabel}${title ? ` \xB7 ${title.slice(0, 90)}` : ""}`, requestHeaders, "fsst");
        stream.format = "mp4";
        stream.behaviorHints.notWebReady = false;
        return stream;
      }
      async function resolveStreamEmbed(embedUrl, referer, sourceLabel = "MegaKino") {
        const res = await fetchWithTimeout(embedUrl, { headers: { "User-Agent": UA, Referer: referer || embedUrl, Accept: "text/html,application/xhtml+xml" } }, 14e3);
        if (!res.ok) throw new Error(`StreamEmbed HTTP ${res.status}`);
        const html = await res.text();
        if (/Video is not ready/i.test(html)) throw new Error("StreamEmbed not ready");
        const vm = html.match(/video\s*=\s*(\{[\s\S]*?\});/);
        if (!vm) throw new Error("StreamEmbed video JSON missing");
        let video;
        try {
          video = JSON.parse(vm[1]);
        } catch {
          throw new Error("StreamEmbed video JSON invalid");
        }
        if (!video.uid || !video.md5 || !video.id) throw new Error("StreamEmbed ids missing");
        const origin = new URL(embedUrl).origin;
        const m3u8Url = new URL(`/m3u8/${video.uid}/${video.md5}/master.txt?s=1&id=${video.id}&cache=${video.status ?? 1}`, origin).toString();
        let quality = "720p";
        try {
          if (video.quality) {
            const qs = JSON.parse(video.quality);
            const first = Array.isArray(qs) ? String(qs[0] || "") : "";
            if (/2160|4k/i.test(first)) quality = "4K";
            else if (/1080/.test(first)) quality = "1080p";
            else if (/720/.test(first)) quality = "720p";
            else if (first) quality = "SD";
          }
        } catch {
        }
        const requestHeaders = { "User-Agent": UA, Referer: `${origin}/`, Origin: origin, Accept: "*/*" };
        let title = "";
        try {
          title = decodeURIComponent(video.title || "");
        } catch {
          title = String(video.title || "");
        }
        const label = `StreamEmbed (${quality}) \xB7 ${sourceLabel}${title ? ` \xB7 ${title.slice(0, 80)}` : ""}`;
        return rawStream(m3u8Url, quality, label, requestHeaders, "streamembed");
      }
      async function resolveMegaKinoStreams(type, id) {
        if (type !== "movie") return { streams: [], errors: [], hostCount: 0, pageUrl: null };
        let meta = null;
        try {
          const res = await fetchWithTimeout(`https://v3-cinemeta.strem.io/meta/movie/${encodeURIComponent(id)}.json`, { headers: { Accept: "application/json", "User-Agent": UA } }, 8e3);
          if (res.ok) meta = (await res.json()).meta;
        } catch {
          return { streams: [], errors: [], hostCount: 0, pageUrl: null };
        }
        if (!meta?.name) return { streams: [], errors: [], hostCount: 0, pageUrl: null };
        const errors = [];
        let base;
        let cookie = "";
        try {
          const home = await fetchWithTimeout("https://megakino2.biz/", { headers: { "User-Agent": UA, Accept: "text/html" } }, 14e3);
          base = home.url || "https://megakino33.com/";
          try {
            await home.body?.cancel();
          } catch {
          }
          const tok = await fetchWithTimeout(new URL("/?yg=token", base).toString(), { method: "HEAD", headers: { "User-Agent": UA, Referer: base } }, 12e3);
          const cookies = tok.headers.getSetCookie ? tok.headers.getSetCookie() : [];
          cookie = cookies.map((c) => c.split(";")[0]).join("; ");
        } catch (e) {
          errors.push(`megakino-home: ${e.message}`);
          return { streams: [], errors, hostCount: 0, pageUrl: null };
        }
        const targetName = String(meta.name);
        const queries = [targetName];
        if (/[:–-]/.test(targetName)) queries.push(targetName.split(/[:–-]/)[0].trim());
        const targetKey = titleTokens(targetName).join(" ");
        if (!targetKey) return { streams: [], errors, hostCount: 0, pageUrl: null };
        let matchUrl = null;
        for (const query of [...new Set(queries)]) {
          try {
            const qs = new URLSearchParams({ do: "search", subaction: "search", search_start: "0", full_search: "0", result_from: "1", story: query });
            const searchUrl = new URL("/index.php?do=search&" + qs.toString(), base).toString();
            const res = await fetchWithTimeout(searchUrl, { headers: { "User-Agent": UA, Referer: base, Cookie: cookie, Accept: "text/html,application/xhtml+xml" } }, 16e3);
            if (!res.ok) {
              errors.push(`megakino-search: HTTP ${res.status}`);
              continue;
            }
            const html = await res.text();
            const candidates = [];
            for (const m of html.matchAll(/<a[^>]+class="poster[^"]*"[^>]*href="([^"]+)"[^>]*>([\s\S]{0,900}?)<\/a>/g)) {
              const inner = m[2].replace(/\s+/g, " ");
              const label = (inner.match(/class="poster__title[^"]*"[^>]*>([^<]+)/) || [])[1] || (inner.match(/alt="([^"]*)"/) || [])[1] || "";
              const key = titleTokens(label).join(" ");
              if (key && key === targetKey) candidates.push(new URL(m[1], base).toString());
            }
            if (candidates.length) {
              matchUrl = candidates[0];
              break;
            }
          } catch (e) {
            errors.push(`megakino-search: ${e.message}`);
          }
        }
        if (!matchUrl) return { streams: [], errors, hostCount: 0, pageUrl: null };
        const streams = [];
        try {
          const res = await fetchWithTimeout(matchUrl, { headers: { "User-Agent": UA, Referer: base, Cookie: cookie, Accept: "text/html,application/xhtml+xml" } }, 16e3);
          if (!res.ok) throw new Error(`page HTTP ${res.status}`);
          const html = await res.text();
          const urls = [...new Set([...html.matchAll(/<iframe[^>]+(?:data-src|src)="([^"]+)"/g)].map((m) => m[1]).map((u) => u.replace(/&amp;/g, "&")))];
          const hosts = urls.filter((u) => /voe\.|kinoger\.ru|watch\.gxplayer\.xyz|bullstream|mp4player/i.test(u));
          await Promise.all(hosts.map(async (embedUrl) => {
            try {
              if (/voe\.|kinoger\.ru/i.test(embedUrl)) streams.push(await resolveVoe(embedUrl, matchUrl, "MegaKino"));
              else streams.push(await resolveStreamEmbed(embedUrl, matchUrl, "MegaKino"));
            } catch (e) {
              errors.push(`megakino-host ${new URL(embedUrl).hostname}: ${e.message}`);
            }
          }));
          return { streams, errors, hostCount: hosts.length, pageUrl: matchUrl };
        } catch (e) {
          errors.push(`megakino-page: ${e.message}`);
          return { streams, errors, hostCount: 0, pageUrl: matchUrl };
        }
      }
      function serienStreamSlug(name) {
        return String(name || "").toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "");
      }
      async function resolveSerienStreamStreams(type, id) {
        if (type !== "series") return { streams: [], errors: [], hostCount: 0, pageUrl: null };
        const parts = String(id || "").split(":");
        const imdbId = parts[0];
        const season = Number(parts[1]) || 1;
        const episode = Number(parts[2]) || 1;
        let meta = null;
        try {
          const res = await fetchWithTimeout(`https://v3-cinemeta.strem.io/meta/series/${encodeURIComponent(imdbId)}.json`, { headers: { Accept: "application/json", "User-Agent": UA } }, 8e3);
          if (res.ok) meta = (await res.json()).meta;
        } catch {
          return { streams: [], errors: [], hostCount: 0, pageUrl: null };
        }
        if (!meta?.name) return { streams: [], errors: [], hostCount: 0, pageUrl: null };
        const base = "https://serienstream.to";
        const searchCache = serienStreamSlugCache;
        let slug = searchCache.get(meta.name) || null;
        const candidates = [];
        if (slug) candidates.push(slug);
        const directSlug = serienStreamSlug(meta.name);
        if (directSlug && !candidates.includes(directSlug)) candidates.push(directSlug);
        const epPathFor = (s) => `/serie/${s}/staffel-${season}/episode-${episode}`;
        let pageUrl = null;
        let html = "";
        let pageRes = null;
        for (const cand of candidates) {
          try {
            const res = await fetchWithTimeout(base + epPathFor(cand), { headers: { "User-Agent": UA, Accept: "text/html,application/xhtml+xml", Referer: base + "/" } }, 16e3);
            if (res.ok) {
              const txt = await res.text();
              if (/player-iframe|episode-links/i.test(txt)) {
                slug = cand;
                pageUrl = res.url || base + epPathFor(cand);
                html = txt;
                pageRes = res;
                break;
              }
            }
          } catch {
          }
        }
        if (!pageUrl) return { streams: [], errors: [], hostCount: 0, pageUrl: null };
        searchCache.set(meta.name, slug);
        const errors = [];
        try {
          const cookies = pageRes.headers.getSetCookie ? pageRes.headers.getSetCookie() : [];
          const cookieHeader = cookies.map((c) => c.split(";")[0]).join("; ");
          const csrf = (html.match(/name="_token"\s+value="([^"]+)"/) || [])[1];
          const srcRaw = decodeHtml((html.match(/id="player-iframe"[^>]*src="([^"]+)"/) || [])[1] || "");
          const t = srcRaw ? new URL(srcRaw, base).searchParams.get("t") : null;
          const challengeUrlRaw = decodeHtml((html.match(/data-altcha-challenge-url="([^"]+)"/) || [])[1] || "");
          const challengeUrl = challengeUrlRaw ? new URL(challengeUrlRaw, base).toString() : null;
          if (!csrf || !t || !challengeUrl) throw new Error("gate fields missing");
          const cr = await fetchWithTimeout(challengeUrl, { headers: { "User-Agent": UA, Accept: "application/json", Referer: pageUrl, Cookie: cookieHeader, "X-Requested-With": "XMLHttpRequest" } }, 14e3);
          if (!cr.ok) throw new Error(`altcha HTTP ${cr.status}`);
          const ch = await cr.json();
          const algoMap = { "SHA-256": "sha256", "SHA-384": "sha384", "SHA-512": "sha512", "SHA-1": "sha1" };
          const algo = algoMap[String(ch.algorithm || "SHA-256").toUpperCase()] || "sha256";
          const maxnumber = Math.min(Number(ch.maxnumber) || 1e5, 2e6);
          let number = -1;
          for (let n = 0; n <= maxnumber; n++) {
            if (crypto.createHash(algo).update(String(ch.salt) + n).digest("hex") === ch.challenge) {
              number = n;
              break;
            }
          }
          if (number < 0) throw new Error("altcha unsolved");
          const payload = Buffer.from(JSON.stringify({ algorithm: ch.algorithm || "SHA-256", challenge: ch.challenge, number, salt: ch.salt, signature: ch.signature })).toString("base64");
          const pr = await fetchWithTimeout(base + "/r", {
            method: "POST",
            headers: { "User-Agent": UA, "Content-Type": "application/x-www-form-urlencoded", Referer: pageUrl, Origin: base, Cookie: cookieHeader, Accept: "text/html,application/xhtml+xml" },
            body: new URLSearchParams({ _token: csrf, t, altcha: payload }).toString(),
            redirect: "manual"
          }, 16e3);
          let hostUrl = (pr.headers.get("location") || "").trim();
          if (!hostUrl) {
            const body = await pr.text();
            hostUrl = decodeHtml((body.match(/url=['"](https?:\/\/[^'"]+)['"]/i) || body.match(/href="(https?:\/\/[^"]+)"/i) || [])[1] || "");
          }
          if (!hostUrl) throw new Error(`gate redirect missing (HTTP ${pr.status})`);
          const abs = new URL(hostUrl, base).toString();
          const host = new URL(abs).hostname;
          const streams = [];
          if (/voe\.|kinoger\.ru/i.test(host)) streams.push(await resolveVoe(abs, pageUrl, "SerienStream"));
          else if (/playmogo\.|dood|dogo|ds2play|dsvplay|myvidplay|vidply|doply|vide0|vvide0|d-s\./i.test(host)) streams.push(await resolveDoodstream(abs, pageUrl, "SerienStream"));
          else if (/vidsonic/i.test(host)) streams.push(await resolveVidsonic(abs, pageUrl, "SerienStream"));
          else if (/fsst\./i.test(host)) streams.push(await resolveFsst(abs, pageUrl, "SerienStream"));
          else if (/watch\.gxplayer\.xyz|bullstream|mp4player/i.test(host)) streams.push(await resolveStreamEmbed(abs, pageUrl, "SerienStream"));
          else {
            errors.push(`serienstream-host ${host}: unsupported`);
            return { streams, errors, hostCount: 1, pageUrl, hostUrl: abs };
          }
          return { streams, errors, hostCount: 1, pageUrl, hostUrl: abs };
        } catch (e) {
          errors.push(`serienstream: ${e.message}`);
          return { streams: [], errors, hostCount: 0, pageUrl };
        }
      }
      var serienStreamSlugCache = /* @__PURE__ */ new Map();
      async function resolveEinschaltenStreams(id) {
        let meta = null;
        try {
          const res = await fetchWithTimeout(`https://v3-cinemeta.strem.io/meta/movie/${encodeURIComponent(id)}.json`, { headers: { Accept: "application/json", "User-Agent": UA } }, 8e3);
          if (res.ok) meta = (await res.json()).meta;
        } catch {
          return { streams: [], errors: [], hostCount: 0 };
        }
        const tmdbId = meta?.moviedb_id;
        if (!tmdbId) return { streams: [], errors: [], hostCount: 0 };
        const pageUrl = `https://einschalten.in/movies/${tmdbId}`;
        const streams = [];
        const errors = [];
        try {
          const res = await fetchWithTimeout(`https://einschalten.in/api/movies/${encodeURIComponent(tmdbId)}/watch`, {
            headers: { "User-Agent": UA, Accept: "application/json", Referer: pageUrl, Origin: "https://einschalten.in" }
          }, 12e3);
          if (res.status === 404) return { streams, errors, hostCount: 0, pageUrl };
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          const data = await res.json();
          if (!data.streamUrl) return { streams, errors, hostCount: 0, pageUrl };
          const streamUrl = new URL(data.streamUrl, "https://einschalten.in/").toString();
          const host = new URL(streamUrl).hostname;
          if (/playmogo\.|dood|dogo|ds2play|dsvplay|myvidplay|vidply|doply|vide0|vvide0|d-s\./i.test(host)) {
            streams.push(await resolveDoodstream(streamUrl, pageUrl, "Einschalten"));
          } else if (/voe\.|kinoger\.ru/i.test(host)) {
            streams.push(await resolveVoe(streamUrl, pageUrl, "Einschalten"));
          } else if (/\.m3u8(?:\?|$)/i.test(streamUrl)) {
            const requestHeaders = { "User-Agent": UA, Referer: pageUrl };
            streams.push(rawStream(streamUrl, "720p", `Einschalten (${data.releaseName || host})`, requestHeaders, "einschalten"));
          } else {
            errors.push(`einschalten-host ${host}: unsupported`);
          }
        } catch (e) {
          errors.push(`einschalten: ${e.message}`);
        }
        return { streams, errors, hostCount: streams.length ? 1 : 0, pageUrl, releaseName: void 0 };
      }
      async function resolveKinoGerPageStreams(pageUrl, type = "movie", id = null) {
        const errors = [];
        let html = "";
        try {
          const res = await fetchWithTimeout(pageUrl, { headers: { "User-Agent": UA, Accept: "text/html,application/xhtml+xml", Referer: "https://kinoger.to/" } }, 16e3);
          if (res.ok) html = await res.text();
        } catch {
        }
        if (!/\.show\(/.test(html)) {
          const c = curlText(pageUrl, { referer: "https://kinoger.to/", timeoutSec: 22, headers: { Accept: "text/html,application/xhtml+xml" } });
          if (c.ok) html = c.body;
          else errors.push(`kinoger-page: HTTP ${c.status}`);
        }
        const parts = String(id || "").split(":");
        const season = Number(parts[1]) || 1;
        const episode = Number(parts[2]) || 1;
        const embeds = [];
        for (const block of html.matchAll(/\.show\(\s*\d+\s*,\s*(\[\[[\s\S]*?\]\])\s*(?:,\s*[\d.]+\s*)?\)/g)) {
          const seasonArrays = [];
          for (const sm of block[1].matchAll(/\[([^\[\]]*)\]/g)) {
            seasonArrays.push([...sm[1].matchAll(/https?:\/\/[^'",\s\]]+/g)].map((x) => x[0].replace(/\\\//g, "/")));
          }
          if (type === "series") {
            const eps = seasonArrays[Math.max(0, season - 1)] || [];
            const selected = eps[Math.max(0, episode - 1)];
            if (selected) embeds.push(selected);
          } else {
            for (const arr of seasonArrays) for (const u of arr) embeds.push(u);
          }
        }
        const uniqueEmbeds = [...new Set(embeds)];
        const streams = [];
        await Promise.all(uniqueEmbeds.map(async (embedUrl) => {
          try {
            if (/playmogo\.|dood|dogo|ds2play|dsvplay|myvidplay|vidply|doply|vide0|vvide0|d-s\./i.test(embedUrl)) {
              streams.push(await resolveDoodstream(embedUrl, pageUrl, "KinoGer"));
            } else if (/voe\.|kinoger\.ru/i.test(embedUrl)) {
              streams.push(await resolveVoe(embedUrl, pageUrl, "KinoGer"));
            } else if (/fsst\./i.test(embedUrl)) {
              streams.push(await resolveFsst(embedUrl, pageUrl, "KinoGer"));
            } else if (/vidsonic/i.test(embedUrl)) {
              streams.push(await resolveVidsonic(embedUrl, pageUrl, "KinoGer"));
            } else if (/watch\.gxplayer\.xyz|bullstream|mp4player/i.test(embedUrl)) {
              streams.push(await resolveStreamEmbed(embedUrl, pageUrl, "KinoGer"));
            }
          } catch (e) {
            errors.push(`kinoger-host ${new URL(embedUrl).hostname}: ${e.message}`);
          }
        }));
        return { streams, errors, hostCount: uniqueEmbeds.length, pageUrl, embeds: uniqueEmbeds };
      }
      async function resolveAutoKinoGerStreams(type, id) {
        const pageUrl = await findKinoGerPage(type, id);
        if (!pageUrl) return { streams: [], errors: ["no-kinoger-match"], hostCount: 0 };
        const resolved = await resolveKinoGerPageStreams(pageUrl, type, id);
        return { ...resolved, usedDynamic: resolved.streams.length > 0, pageUrl };
      }
      var KKISTE_BASE = "https://kkiste.club";
      var kkisteSearchCache = /* @__PURE__ */ new Map();
      var kkisteWatchCache = /* @__PURE__ */ new Map();
      var kkisteResolveCache = /* @__PURE__ */ new Map();
      function kkisteNormUrl(value) {
        let s = String(value || "").trim();
        if (s.startsWith("//")) s = "https:" + s;
        return s.replace(/^http:\/\//i, "https://");
      }
      function kkisteHost(url) {
        try {
          return new URL(url).hostname.toLowerCase();
        } catch {
          return "";
        }
      }
      function kkisteEpisodeMatches(text, season, episode) {
        const s = Number(season) || 1, e = Number(episode) || 1;
        const t = String(text || "");
        return new RegExp(`(?:^|[^a-z0-9])s0*${s}[ ._-]*e0*${e}(?:[^0-9]|$)`, "i").test(t) || new RegExp(`(?:^|[-_/ ])e0*${e}\\.(?:mp4|mkv)(?:[?#]|$)`, "i").test(t);
      }
      async function kkisteFetchJson(url, timeoutMs = 16e3) {
        const res = await fetchWithTimeout(url, {
          headers: { "User-Agent": UA, Accept: "application/json, text/plain, */*", Referer: KKISTE_BASE + "/" }
        }, timeoutMs);
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        return res.json();
      }
      async function kkisteSearch(query) {
        const now = Date.now();
        const hit = kkisteSearchCache.get(query);
        if (hit && now - hit.at < 10 * 60 * 1e3) return hit.value;
        let value = [];
        try {
          const data = await kkisteFetchJson(`${KKISTE_BASE}/data/search/?lang=de&keyword=${encodeURIComponent(query)}`, 14e3);
          if (Array.isArray(data)) value = data;
        } catch {
        }
        kkisteSearchCache.set(query, { at: now, value });
        return value;
      }
      async function kkisteWatch(id) {
        const now = Date.now();
        const hit = kkisteWatchCache.get(id);
        if (hit && now - hit.at < 10 * 60 * 1e3) return hit.value;
        const value = await kkisteFetchJson(`${KKISTE_BASE}/data/watch/?_id=${encodeURIComponent(id)}`, 18e3);
        kkisteWatchCache.set(id, { at: now, value });
        return value;
      }
      function kkisteCachedResolve(key, fn) {
        const now = Date.now();
        const hit = kkisteResolveCache.get(key);
        if (hit && now - hit.at < 20 * 60 * 1e3) return hit.promise;
        const promise = Promise.resolve().then(fn);
        kkisteResolveCache.set(key, { at: now, promise });
        promise.catch(() => {
          if (kkisteResolveCache.get(key)?.promise === promise) kkisteResolveCache.delete(key);
        });
        if (kkisteResolveCache.size > 300) {
          for (const [k, v] of [...kkisteResolveCache.entries()].sort((a, b) => a[1].at - b[1].at).slice(0, 100)) kkisteResolveCache.delete(k);
        }
        return promise;
      }
      async function kkisteProbeDirect(url) {
        try {
          const res = await fetchWithTimeout(url, {
            headers: { "User-Agent": UA, Referer: KKISTE_BASE + "/", Range: "bytes=0-2047", Accept: "*/*" }
          }, 9e3);
          const ct = res.headers.get("content-type") || "";
          try {
            await res.body?.cancel();
          } catch {
          }
          if (!(res.status === 200 || res.status === 206) || !/video|octet-stream|mp4/i.test(ct)) return false;
          return true;
        } catch {
          return false;
        }
      }
      async function resolveKkisteStreams(type, id) {
        const parts = String(id || "").split(":");
        const imdbId = parts[0];
        const season = Number(parts[1]) || 1;
        const episode = Number(parts[2]) || 1;
        let meta = null;
        try {
          const res = await fetchWithTimeout(`https://v3-cinemeta.strem.io/meta/${type}/${encodeURIComponent(imdbId)}.json`, {
            headers: { Accept: "application/json", "User-Agent": UA }
          }, 8e3);
          if (res.ok) meta = (await res.json()).meta;
        } catch {
        }
        const baseName = String(meta?.name || "").trim();
        const queries = [];
        const addQuery = (q) => {
          const v = String(q || "").trim();
          if (v.length >= 3 && !queries.includes(v)) queries.push(v);
        };
        if (baseName) {
          if (type === "series") {
            addQuery(`${baseName} staffel ${season}`);
            addQuery(`${baseName} season ${season}`);
          }
          addQuery(baseName);
          const noArticle = baseName.replace(/^(?:the|der|die|das|a|an)\s+/i, "").trim();
          addQuery(noArticle);
          const words = noArticle.split(/[^A-Za-z0-9ÄÖÜäöüß]+/).filter(Boolean);
          if (words.length > 2) addQuery(words.slice(0, 2).join(" "));
          const shortName = baseName.split(/[:–-]/)[0].trim();
          addQuery(shortName);
        }
        if (!queries.length) return { streams: [], errors: ["kkiste-no-title"], hostCount: 0, pageUrl: null };
        const errors = [];
        const targetImdb = String(imdbId).toLowerCase();
        const isGermanItem = (x) => Number(x.lang) === 2 && !/english/i.test(String(x.title || ""));
        const seasonRe = new RegExp(`(?:staffel|season)\\s*0*${season}(?:\\b|$|[^0-9])`, "i");
        const found = [];
        for (const query of queries) {
          let items = [];
          try {
            items = await kkisteSearch(query);
          } catch (e) {
            errors.push(`kkiste-search: ${e.message}`);
            continue;
          }
          const byImdb = items.filter((x) => String(x.imdb_id || "").toLowerCase() === targetImdb && isGermanItem(x));
          if (!byImdb.length) continue;
          if (type === "series") {
            const seasonItems = byImdb.filter((x) => seasonRe.test(String(x.title || "")));
            if (seasonItems.length) {
              found.push(seasonItems[0]);
              break;
            }
          } else {
            found.push(byImdb[0]);
            break;
          }
        }
        const match = found[0] || null;
        if (!match) return { streams: [], errors: ["kkiste-no-match"], hostCount: 0, pageUrl: null };
        const pageUrl = `${KKISTE_BASE}/watch/${match.slug || "x"}/${match._id}`;
        let watch;
        try {
          watch = await kkisteWatch(match._id);
        } catch (e) {
          errors.push(`kkiste-watch: ${e.message}`);
          return { streams: [], errors, hostCount: 0, pageUrl };
        }
        const all = Array.isArray(watch.streams) ? watch.streams : [];
        if (!all.length) return { streams: [], errors, hostCount: 0, pageUrl };
        const scoped = type === "series" ? all.filter((s) => {
          const hasE = s.e !== void 0 && s.e !== null && s.e !== "" && Number.isFinite(Number(s.e));
          if (hasE) return Number(s.e) === episode;
          return kkisteEpisodeMatches(`${s.release || ""} ${s.quality || ""} ${s.stream || ""}`, season, episode);
        }) : all;
        const ordered = scoped.slice().sort((a, b) => String(b.added || "").localeCompare(String(a.added || "")));
        const buckets = { vidara: [], dood: [], voe: [], direct: [] };
        const seen = /* @__PURE__ */ new Set();
        for (const s of ordered) {
          const url = kkisteNormUrl(s.stream);
          if (!/^https?:\/\//.test(url)) continue;
          const host = kkisteHost(url);
          if (!host) continue;
          let kind = null, key = null, resolveUrl = url;
          let pathParts = [];
          try {
            pathParts = new URL(url).pathname.split("/").filter(Boolean);
          } catch {
            continue;
          }
          if (/vidaraa?\.|vidara\.to|vidara\.so|odysseusa\./i.test(host)) {
            const idx = pathParts.findIndex((x) => x === "e" || x === "v");
            key = idx >= 0 ? pathParts[idx + 1] : pathParts[pathParts.length - 1];
            if (!key) continue;
            kind = "vidara";
            resolveUrl = `https://vidaraa.cc/e/${key}`;
          } else if (/dood|do7go|dsvplay|myvidplay|dooodster|playmogo|d-s\./i.test(host)) {
            const idx = pathParts.findIndex((x) => x === "e" || x === "d");
            if (idx < 0 || pathParts[idx] !== "e" || !pathParts[idx + 1]) continue;
            key = pathParts[idx + 1];
            kind = "dood";
          } else if (/voe(?:-stream)?\.|voe-stream/i.test(host)) {
            const idx = pathParts.findIndex((x) => x === "e");
            key = idx >= 0 ? pathParts[idx + 1] : pathParts[pathParts.length - 1];
            if (!key) continue;
            kind = "voe";
            if (idx < 0) resolveUrl = `https://voe.sx/e/${key}`;
          } else if (/\.(?:mp4|mkv)(?:\?|$)/i.test(url) && !/streamtape|filemoon|upstream|mystream|mixdrop|savefiles|dropload|supervideo|bigwarp|lulu|streamwish|vinovo|veev/i.test(host)) {
            kind = "direct";
            key = url;
          }
          if (!kind) continue;
          const dedupe = `${kind}:${key}`;
          if (seen.has(dedupe)) continue;
          seen.add(dedupe);
          buckets[kind].push({ ...s, url: resolveUrl, host, key });
        }
        const streams = [];
        for (const c of buckets.vidara.slice(0, 2)) {
          try {
            const stream = await kkisteCachedResolve(`vidara:${c.url}`, () => resolveVidara({ url: c.url }, pageUrl, "KKiste"));
            streams.push(stream);
            break;
          } catch (e) {
            errors.push(`kkiste-vidara ${c.key}: ${e.message}`);
          }
        }
        if (!streams.length) {
          for (const c of buckets.dood.slice(0, 2)) {
            try {
              const stream = await kkisteCachedResolve(`dood:${c.url}`, () => resolveDoodstream(c.url, pageUrl, "KKiste"));
              streams.push(stream);
              break;
            } catch (e) {
              errors.push(`kkiste-dood ${c.key}: ${e.message}`);
            }
          }
        }
        if (!streams.length) {
          for (const c of buckets.voe.slice(0, 1)) {
            try {
              const stream = await kkisteCachedResolve(`voe:${c.url}`, () => resolveVoe(c.url, pageUrl, "KKiste"));
              streams.push(stream);
              break;
            } catch (e) {
              errors.push(`kkiste-voe ${c.key}: ${e.message}`);
            }
          }
        }
        if (!streams.length) {
          let directTried = 0;
          for (const c of buckets.direct) {
            if (directTried >= 2) break;
            directTried++;
            const ok = await kkisteProbeDirect(c.url);
            if (!ok) {
              errors.push(`kkiste-direct ${c.host}: unreachable`);
              continue;
            }
            const q = /1080p/i.test(c.release || "") ? "1080p" : /2160p|4k/i.test(c.release || "") ? "4K" : "720p";
            const requestHeaders = { "User-Agent": UA, Referer: KKISTE_BASE + "/" };
            const stream = rawStream(c.url, q, `KKiste direkt (${q}) \xB7 ${c.release || c.host}`, requestHeaders, "kkiste");
            stream.format = "mp4";
            stream.behaviorHints.notWebReady = false;
            streams.push(stream);
            break;
          }
        }
        const hostCount = buckets.vidara.length + buckets.dood.length + buckets.voe.length + buckets.direct.length;
        return { streams, errors, hostCount, pageUrl, usedDynamic: streams.length > 0 };
      }
      function sortWebStreams(streams) {
        const rank = (s) => (/4K/.test(s.name || "") ? 0 : /1080p/.test(s.name || "") ? 1 : /720p/.test(s.name || "") ? 2 : 3) * 10 + (s._staticExtra ? 1 : 0);
        return streams.sort((a, b) => rank(a) - rank(b));
      }
      async function resolveAutoFilmpalastStreams(type, id) {
        const entry = DIRECT_WEB[id];
        if (entry) return resolveDirectWebStreams(id);
        const [fpPage, kgPage, einschalten, megaKino, serienStream, kkiste] = await Promise.all([
          findFilmpalastPage(type, id).catch(() => null),
          findKinoGerPage(type, id).catch(() => null),
          type === "movie" ? resolveEinschaltenStreams(id).catch((e) => ({ streams: [], errors: [e.message], hostCount: 0 })) : Promise.resolve({ streams: [], errors: [], hostCount: 0 }),
          resolveMegaKinoStreams(type, id).catch((e) => ({ streams: [], errors: [e.message], hostCount: 0 })),
          type === "series" ? resolveSerienStreamStreams(type, id).catch((e) => ({ streams: [], errors: [e.message], hostCount: 0 })) : Promise.resolve({ streams: [], errors: [], hostCount: 0 }),
          resolveKkisteStreams(type, id).catch((e) => ({ streams: [], errors: [e.message], hostCount: 0 }))
        ]);
        const jobs = [];
        if (fpPage) jobs.push(resolveFilmpalastHosts(fpPage));
        if (kgPage) jobs.push(resolveKinoGerPageStreams(kgPage, type, id));
        const results = await Promise.all(jobs);
        const streams = [...einschalten.streams || [], ...megaKino.streams || [], ...serienStream.streams || [], ...kkiste.streams || [], ...results.flatMap((r) => r.streams || [])];
        const errors = [
          ...fpPage ? [] : ["no-filmpalast-match"],
          ...kgPage ? [] : ["no-kinoger-match"],
          ...einschalten.errors || [],
          ...megaKino.errors || [],
          ...serienStream.errors || [],
          ...kkiste.errors || [],
          ...results.flatMap((r) => r.errors || [])
        ];
        const hostCount = (einschalten.hostCount || 0) + (megaKino.hostCount || 0) + (serienStream.hostCount || 0) + (kkiste.hostCount || 0) + results.reduce((n, r) => n + (r.hostCount || 0), 0);
        sortWebStreams(streams);
        return { streams, errors, hostCount, usedDynamic: streams.length > 0, pageUrl: fpPage || void 0, kinoGerPage: kgPage || void 0, einschaltenPage: einschalten.pageUrl || void 0, megaKinoPage: megaKino.pageUrl || void 0, serienStreamPage: serienStream.pageUrl || void 0, kkistePage: kkiste.pageUrl || void 0 };
      }
      async function resolveDirectWebStreams(id) {
        const entry = DIRECT_WEB[id];
        if (!entry) return { streams: [], errors: ["not-registered"], usedDynamic: false, hostCount: 0 };
        const jobs = [
          resolveFilmpalastHosts(entry.filmpalastUrl),
          resolveEinschaltenStreams(id),
          resolveMegaKinoStreams("movie", id),
          resolveKkisteStreams("movie", id).catch((e) => ({ streams: [], errors: [e.message], hostCount: 0 })).then((r) => ({ streams: r.streams || [], errors: r.errors || [], hostCount: r.hostCount || 0 }))
        ];
        let kgPage = entry.kinoGerUrl;
        if (!kgPage) {
          try {
            kgPage = await findKinoGerPage("movie", id);
          } catch {
            kgPage = null;
          }
        }
        if (kgPage) jobs.push(resolveKinoGerPageStreams(kgPage, "movie", id));
        const results = await Promise.all(jobs);
        const streams = results.flatMap((r) => r.streams || []);
        const errors = results.flatMap((r) => r.errors || []);
        const hostCount = results.reduce((n, r) => n + (r.hostCount || 0), 0);
        for (const s of loadManualExtras(id, entry.staticExtrasFromManual)) streams.push({ ...s, _staticExtra: true });
        sortWebStreams(streams);
        return { streams, errors, usedDynamic: streams.some((s) => !s._staticExtra), hostCount };
      }
      module.exports = { resolveDirectWebStreams, resolveAutoFilmpalastStreams, resolveAutoKinoGerStreams, findFilmpalastPage, findKinoGerPage, resolveDoodstream, resolveVoe, resolveVidara, resolveVidsonic, resolveFsst, resolveStreamEmbed, resolveEinschaltenStreams, resolveMegaKinoStreams, resolveSerienStreamStreams, resolveKkisteStreams, decodeVoePayload, DIRECT_WEB };
    }
  });

  // addon/server.js
  var require_server = __commonJS({
    "addon/server.js"() {
      "use strict";
      var http = __require("node:http");
      var fs = __require("node:fs");
      var path = __require("node:path");
      var crypto = __require("node:crypto");
      var { AsyncLocalStorage } = __require("node:async_hooks");
      var { spawn } = __require("node:child_process");
      var { Readable } = __require("node:stream");
      var { buildStreams, evaluateStream } = require_filter();
      var { resolveDirectWebStreams, resolveAutoFilmpalastStreams, DIRECT_WEB } = require_web_resolvers();
      var ROOT = __dirname;
      var WORKSPACE = path.join(ROOT, "..");
      var CONFIG_PATH = process.env.DEUTSCH_ULTRA_CONFIG || path.join(ROOT, "config.json");
      var config = JSON.parse(fs.readFileSync(CONFIG_PATH, "utf8"));
      var PORT = Number(process.env.PORT || config.port || 7811);
      var HOST = config.host || "127.0.0.1";
      var ADDON_ID = "org.deutschultra.addon";
      var VERSION = "1.5.0";
      var IOS_EMBEDDED = process.env.DEUTSCH_ULTRA_IOS === "1";
      var CATALOG_FILE = path.join(ROOT, "catalogs.json");
      var SCENE_RD_FILE = path.join(ROOT, "scene-rd.json");
      var VPN_DIR = path.join(WORKSPACE, "vpn");
      var VPN_STATUS_PATH = path.join(VPN_DIR, "vpn-status.json");
      var VPN_REQUEST_PATH = path.join(VPN_DIR, "control-request.json");
      var VPN_ACTIVE_PATH = path.join(VPN_DIR, "active-server.json");
      var ELEVATED_JOBS_DIR = "C:\\ProgramData\\DeutschUltra\\jobs";
      var GUARD_SCRIPT = "C:\\ProgramData\\DeutschUltra\\nordlynx-guard.ps1";
      var ADDON_LOG_PATH = path.join(WORKSPACE, "logs", "addon.log");
      var logCounter = 0;
      function writeAddonLog(message) {
        if (IOS_EMBEDDED) console.log(`[addon] ${message}`);
        try {
          fs.mkdirSync(path.dirname(ADDON_LOG_PATH), { recursive: true });
          fs.appendFileSync(ADDON_LOG_PATH, `[${(/* @__PURE__ */ new Date()).toISOString()}] ${message}
`, "utf8");
          logCounter++;
          if (logCounter % 100 === 0 && fs.existsSync(ADDON_LOG_PATH) && fs.statSync(ADDON_LOG_PATH).size > 6 * 1024 * 1024) {
            try {
              fs.renameSync(ADDON_LOG_PATH, `${ADDON_LOG_PATH}.1`);
            } catch {
            }
          }
        } catch {
        }
      }
      var cache = /* @__PURE__ */ new Map();
      var validationCache = /* @__PURE__ */ new Map();
      var validationStats = { checked: 0, slateRejected: 0, ready: 0, errors: 0 };
      var ensureVpnPromise = null;
      var stats = {
        startedAt: (/* @__PURE__ */ new Date()).toISOString(),
        requests: 0,
        cacheHits: 0,
        upstreamCalls: 0,
        upstreamErrors: 0,
        filteredStreams: 0,
        lastRequest: null
      };
      var baseUrlStorage = new AsyncLocalStorage();
      function baseUrl() {
        const store = baseUrlStorage.getStore();
        return (store || config.publicUrl || `http://${HOST}:${PORT}`).replace(/\/$/, "");
      }
      function loadCatalogs() {
        try {
          const parsed = JSON.parse(fs.readFileSync(CATALOG_FILE, "utf8"));
          return Array.isArray(parsed.catalogs) ? parsed : { catalogs: [] };
        } catch {
          return { catalogs: [] };
        }
      }
      function buildManifest() {
        const catalogsFile = loadCatalogs();
        const manifestCatalogs = catalogsFile.catalogs.map(({ items, ...catalog }) => catalog);
        const catalogs = IOS_EMBEDDED ? manifestCatalogs : [{ type: "other", id: "vpn", name: "\u{1F512} NordLynx VPN" }, ...manifestCatalogs];
        return {
          id: ADDON_ID,
          version: VERSION,
          name: IOS_EMBEDDED ? "Deutsch Ultra 4K" : "Deutsch Ultra 4K \xB7 NordLynx",
          description: IOS_EMBEDDED ? "\u{1F1E9}\u{1F1EA} Nur deutscher Ton \xB7 \u26A1 Torrents nur \xFCber Real-Debrid \xB7 4K UHD / Dolby Vision / HDR / BluRay-REMUX / Atmos zuerst, 1080p als Fallback. Aggregiert Torrentio, TorrentsDB, MediaFusion, Comet und StremThru Torz, verwirft jeden Stream ohne belegte deutsche Audiospur und priorisiert die besten deutschen Real-Debrid-Quellen. Inklusive 4K-UHD-, Dolby-Vision- und BluRay/Atmos-Katalogen." : "\u{1F1E9}\u{1F1EA} Nur deutscher Ton \xB7 \u26A1 Torrents nur \xFCber Real-Debrid \xB7 \u{1F512} echter NordLynx-WireGuard-Tunnel mit Auto-Connect (ohne NordVPN-App). Aggregiert Torrentio (28 Tracker), MediaFusion, Comet und StremThru Torz, verwirft jeden Stream ohne belegte deutsche Audiospur, priorisiert 4K UHD / Dolby Vision / HDR / BluRay-REMUX / Atmos und validiert jeden RD-Stream. F\xFCr Filme & Serien ohne bzw. mit wenigen deutschen RD-Streams: dynamische deutsche Web-Quellen (Filmpalast FireStream/Vidara/VOE/Vidsonic, KinoGer Fsst/VOE/Dood, Einschalten, MegaKino, SerienStream \u2013 inkl. ganzer Staffeln wie Stranger Things, Dexter & Henry Danger) + WebStreamr. Inklusive 4K-UHD-, Dolby-Vision- und BluRay/Atmos-Katalogen.",
          logo: `${baseUrl()}/logo.svg`,
          background: `${baseUrl()}/${IOS_EMBEDDED ? "bg.svg" : "vpn-bg.svg"}`,
          types: IOS_EMBEDDED ? ["movie", "series"] : ["movie", "series", "other"],
          resources: ["stream", "catalog", "meta"],
          catalogs,
          behaviorHints: { configurable: true, configurationRequired: false }
        };
      }
      function setCors(res) {
        res.setHeader("Access-Control-Allow-Origin", "*");
        res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        res.setHeader("Access-Control-Allow-Headers", "Content-Type, Accept");
        res.setHeader("Access-Control-Max-Age", "86400");
      }
      function sendJson(res, status, payload, extraHeaders = {}) {
        setCors(res);
        res.writeHead(status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store", ...extraHeaders });
        res.end(JSON.stringify(payload));
      }
      function sendText(res, status, body, contentType = "text/plain; charset=utf-8") {
        setCors(res);
        res.writeHead(status, { "Content-Type": contentType, "Cache-Control": "no-store" });
        res.end(body);
      }
      function redirect(res, location, status = 302) {
        setCors(res);
        res.writeHead(status, { Location: location, "Cache-Control": "no-store" });
        res.end();
      }
      function readVpnStatus() {
        if (IOS_EMBEDDED) return { connected: true, fresh: true, updatedAt: (/* @__PURE__ */ new Date()).toISOString(), serverName: "NordLynx iOS", ip: "127.0.0.1", org: "NordLynx", ageSeconds: 0 };
        try {
          const raw = JSON.parse(fs.readFileSync(VPN_STATUS_PATH, "utf8"));
          const updated = new Date(raw.updatedAt || 0).getTime();
          const ageSeconds = Math.max(0, Math.round((Date.now() - updated) / 1e3));
          return { ...raw, ageSeconds, fresh: ageSeconds <= 90 };
        } catch {
          return null;
        }
      }
      function readActiveServer() {
        try {
          return JSON.parse(fs.readFileSync(VPN_ACTIVE_PATH, "utf8"));
        } catch {
          return null;
        }
      }
      function loadManualStreams(id) {
        try {
          const manual = JSON.parse(fs.readFileSync(path.join(ROOT, "manual-streams.json"), "utf8"));
          return Array.isArray(manual[id]) ? manual[id] : [];
        } catch {
          return [];
        }
      }
      var sceneRdDirectCache = /* @__PURE__ */ new Map();
      var sceneRdTorrentLinks = /* @__PURE__ */ new Map();
      function loadSceneRdStore() {
        try {
          return JSON.parse(fs.readFileSync(SCENE_RD_FILE, "utf8"));
        } catch {
          return null;
        }
      }
      async function refreshSceneRdDirect(entry) {
        const now = Date.now();
        let rdLink = entry.rdLink || (entry.torrentId ? sceneRdTorrentLinks.get(entry.torrentId) : null);
        if (!rdLink && entry.torrentId && config.realDebridApiKey) {
          try {
            const res = await fetch(`https://api.real-debrid.com/rest/1.0/torrents/info/${encodeURIComponent(entry.torrentId)}`, {
              headers: { Authorization: `Bearer ${config.realDebridApiKey}` },
              signal: AbortSignal.timeout(6e3)
            });
            if (res.ok) {
              const info = await res.json();
              if (info.status === "downloaded" && info.links?.[0]) {
                rdLink = info.links[0];
                sceneRdTorrentLinks.set(entry.torrentId, rdLink);
              }
            }
          } catch {
          }
        }
        if (!rdLink) return entry.direct || null;
        const cached = sceneRdDirectCache.get(rdLink);
        if (cached && now - cached.at < 15 * 60 * 1e3) return cached.direct;
        if (config.realDebridApiKey) {
          try {
            const res = await fetch("https://api.real-debrid.com/rest/1.0/unrestrict/link", {
              method: "POST",
              headers: { Authorization: `Bearer ${config.realDebridApiKey}`, "Content-Type": "application/x-www-form-urlencoded" },
              body: new URLSearchParams({ link: rdLink }).toString(),
              signal: AbortSignal.timeout(8e3)
            });
            if (res.ok) {
              const json = await res.json();
              if (json.download) {
                sceneRdDirectCache.set(rdLink, { direct: json.download, at: now });
                return json.download;
              }
            }
          } catch {
          }
        }
        return entry.direct || cached?.direct || null;
      }
      function sceneSizeLabel(bytes) {
        const n = Number(bytes);
        if (!Number.isFinite(n) || n <= 0) return null;
        if (n >= 1024 ** 3) return `${(n / 1024 ** 3).toFixed(2)} GB`;
        if (n >= 1024 ** 2) return `${Math.round(n / 1024 ** 2)} MB`;
        return `${Math.round(n / 1024)} KB`;
      }
      async function fetchSceneRdStreams(type, id) {
        const started = Date.now();
        const store = loadSceneRdStore();
        const entries = Array.isArray(store?.entries?.[id]) ? store.entries[id] : [];
        if (!entries.length) return { streams: [], latencyMs: Date.now() - started, error: null, attempts: 1 };
        try {
          const built = await Promise.all(entries.map(async (entry) => {
            const url = await refreshSceneRdDirect(entry);
            if (!url) return null;
            const filename = entry.filename || entry.release || "BTDig scene release";
            const sizeLabel = sceneSizeLabel(entry.size);
            return {
              name: "\u{1F1E9}\u{1F1EA} RD+ | BTDig Scene",
              title: [`\u{1F4C4} ${filename}`, sizeLabel ? `\u{1F4BE} ${sizeLabel}` : null, `\u2699\uFE0F ${entry.source || "BTDig"} \xB7 Scene`].filter(Boolean).join("\n"),
              url,
              behaviorHints: {
                filename,
                ...Number.isFinite(Number(entry.size)) && Number(entry.size) > 0 ? { videoSize: Number(entry.size) } : {}
              }
            };
          }));
          return { streams: built.filter(Boolean), latencyMs: Date.now() - started, error: null, attempts: 1 };
        } catch (error) {
          return { streams: [], latencyMs: Date.now() - started, error: error?.message || String(error), attempts: 1 };
        }
      }
      function submitElevatedJob(command, timeoutMs = 25e3) {
        return new Promise((resolve) => {
          try {
            fs.mkdirSync(ELEVATED_JOBS_DIR, { recursive: true });
            const id = `${Date.now()}-${crypto.randomBytes(4).toString("hex")}`;
            const jobPath = path.join(ELEVATED_JOBS_DIR, `${id}.job.json`);
            const tmpPath = path.join(ELEVATED_JOBS_DIR, `${id}.tmp`);
            const resultPath = path.join(ELEVATED_JOBS_DIR, `${id}.result.json`);
            fs.writeFileSync(tmpPath, JSON.stringify({ id, command, timeoutSeconds: Math.ceil(timeoutMs / 1e3), createdAt: (/* @__PURE__ */ new Date()).toISOString() }), "utf8");
            fs.renameSync(tmpPath, jobPath);
            const deadline = Date.now() + timeoutMs + 5e3;
            const timer = setInterval(() => {
              try {
                if (fs.existsSync(resultPath)) {
                  clearInterval(timer);
                  let result = null;
                  try {
                    result = JSON.parse(fs.readFileSync(resultPath, "utf8"));
                  } catch {
                  }
                  try {
                    fs.unlinkSync(resultPath);
                  } catch {
                  }
                  resolve(result || { exitCode: 1, stdout: "", stderr: "invalid result" });
                } else if (Date.now() > deadline) {
                  clearInterval(timer);
                  resolve({ exitCode: 124, stdout: "", stderr: "elevated job timeout" });
                }
              } catch (e) {
                clearInterval(timer);
                resolve({ exitCode: 1, stdout: "", stderr: e.message });
              }
            }, 150);
          } catch (error) {
            resolve({ exitCode: 1, stdout: "", stderr: error.message });
          }
        });
      }
      function requestVpnAction(action, { wait = true } = {}) {
        try {
          const tmp = `${VPN_REQUEST_PATH}.tmp`;
          fs.writeFileSync(tmp, JSON.stringify({ action, requestedAt: (/* @__PURE__ */ new Date()).toISOString() }), "utf8");
          fs.renameSync(tmp, VPN_REQUEST_PATH);
        } catch (error) {
          console.error("Could not write VPN control request:", error.message);
          return Promise.resolve(null);
        }
        if (!wait) return Promise.resolve(null);
        return submitElevatedJob(`& '${GUARD_SCRIPT}'`, 26e3);
      }
      function ensureVpnReady() {
        if (IOS_EMBEDDED) return Promise.resolve(readVpnStatus());
        const status = readVpnStatus();
        if (status && status.connected && status.fresh) return Promise.resolve(status);
        if (ensureVpnPromise) return ensureVpnPromise;
        ensureVpnPromise = (async () => {
          const msg = `NordLynx not ready (${status ? `connected=${status.connected}, age=${status.ageSeconds}s` : "no status"}) -> auto-connect`;
          writeAddonLog(msg);
          console.log(`[${(/* @__PURE__ */ new Date()).toISOString()}] ${msg}`);
          await requestVpnAction("connect");
          let after = readVpnStatus();
          for (let i = 0; i < 10 && (!after || !after.fresh); i++) {
            await new Promise((r) => setTimeout(r, 300));
            after = readVpnStatus();
          }
          return after;
        })().finally(() => {
          ensureVpnPromise = null;
        });
        return ensureVpnPromise;
      }
      async function validateRealDebrid() {
        if (!config.realDebridApiKey) return { ok: false, error: "no-api-key" };
        try {
          const res = await fetch("https://api.real-debrid.com/rest/1.0/user", {
            headers: { Authorization: `Bearer ${config.realDebridApiKey}`, Accept: "application/json" },
            signal: AbortSignal.timeout(8e3)
          });
          if (!res.ok) return { ok: false, status: res.status };
          const user = await res.json();
          return { ok: user.type === "premium" || user.type === "premium_plus", type: user.type, username: user.username, expiration: user.expiration, points: user.points };
        } catch (error) {
          return { ok: false, error: error?.message || String(error) };
        }
      }
      var DEFAULT_HLS_HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        Accept: "*/*"
      };
      function encodeHlsHeaders(headers) {
        const clean = {};
        for (const [k, v] of Object.entries(headers || {})) if (v) clean[k] = String(v);
        if (!Object.keys(clean).length) return "";
        return Buffer.from(JSON.stringify(clean), "utf8").toString("base64url");
      }
      function decodeHlsHeaders(value) {
        if (!value) return {};
        try {
          const parsed = JSON.parse(Buffer.from(String(value), "base64url").toString("utf8"));
          const out = {};
          for (const [k, v] of Object.entries(parsed || {})) if (["origin", "referer", "user-agent", "accept", "accept-language", "cookie"].includes(String(k).toLowerCase())) out[k] = String(v);
          if (out.origin && !out.referer) out.referer = out.origin.endsWith("/") ? out.origin : `${out.origin}/`;
          return out;
        } catch {
          return {};
        }
      }
      function proxyWebStream(raw) {
        if (!raw || !raw.url || raw.url.startsWith(`${baseUrl()}/hls/`)) return raw;
        const originalHints = raw.behaviorHints || {};
        const requestHeaders = { ...originalHints.proxyHeaders?.request || originalHints.proxyHeaders || {} };
        const isMp4 = raw.format === "mp4";
        if (isMp4 && !Object.keys(requestHeaders).length) return raw;
        const originKey = Object.keys(requestHeaders).find((k) => k.toLowerCase() === "origin");
        const refererKey = Object.keys(requestHeaders).find((k) => k.toLowerCase() === "referer");
        if (originKey && !refererKey) {
          const origin = String(requestHeaders[originKey]);
          requestHeaders.Referer = origin.endsWith("/") ? origin : `${origin}/`;
        }
        const headerParam = encodeHlsHeaders(requestHeaders);
        const proxiedUrl = isMp4 ? `${baseUrl()}/hls/seg.mp4?u=${encodeURIComponent(raw.url)}${headerParam ? `&h=${headerParam}` : ""}` : `${baseUrl()}/hls/master.m3u8?u=${encodeURIComponent(raw.url)}${headerParam ? `&h=${headerParam}` : ""}`;
        const hints = { ...originalHints, notWebReady: false };
        delete hints.proxyHeaders;
        return { ...raw, url: proxiedUrl, behaviorHints: hints };
      }
      function hlsPlaylistUrl(remoteUrl, headerParam) {
        return `${baseUrl()}/hls/playlist.m3u8?u=${encodeURIComponent(remoteUrl)}${headerParam ? `&h=${headerParam}` : ""}`;
      }
      function hlsSegmentUrl(remoteUrl, headerParam, ext = "ts") {
        return `${baseUrl()}/hls/seg.${ext}?u=${encodeURIComponent(remoteUrl)}${headerParam ? `&h=${headerParam}` : ""}`;
      }
      function rewriteHlsPlaylist(text, playlistUrl, headerParam) {
        const isMaster = /#EXT-X-STREAM-INF/i.test(text);
        const hasMap = /#EXT-X-MAP/i.test(text);
        const segExt = hasMap ? "m4s" : "ts";
        const lines = text.split(/\r?\n/);
        const out = [];
        for (const rawLine of lines) {
          const line = rawLine.trim();
          if (!line) {
            out.push("");
            continue;
          }
          if (line.startsWith("#")) {
            if (line.includes('URI="')) {
              out.push(line.replace(/URI="([^"]+)"/g, (match, uri) => {
                let abs2;
                try {
                  abs2 = new URL(uri, playlistUrl).toString();
                } catch {
                  return match;
                }
                if (/^#EXT-X-(?:I-FRAME-STREAM-INF|MEDIA)/i.test(line)) return `URI="${hlsPlaylistUrl(abs2, headerParam)}"`;
                if (/^#EXT-X-MAP/i.test(line)) return `URI="${hlsSegmentUrl(abs2, headerParam, hasMap ? "mp4" : "ts")}"`;
                const ext = /\.m3u8(?:\?|$)/i.test(abs2) ? null : /\.(?:m4s|mp4)(?:\?|$)/i.test(abs2) ? "m4s" : "key";
                return `URI="${ext ? hlsSegmentUrl(abs2, headerParam, ext) : hlsPlaylistUrl(abs2, headerParam)}"`;
              }));
            } else {
              out.push(rawLine);
            }
            continue;
          }
          let abs;
          try {
            abs = new URL(line, playlistUrl).toString();
          } catch {
            out.push(rawLine);
            continue;
          }
          if (isMaster) out.push(hlsPlaylistUrl(abs, headerParam));
          else out.push(hlsSegmentUrl(abs, headerParam, segExt));
        }
        return out.join("\n");
      }
      async function serveHlsPlaylist(req, res, url) {
        const target = url.searchParams.get("u");
        if (!target || !/^https?:\/\//.test(target)) return sendText(res, 400, "missing HLS url");
        const headerParam = url.searchParams.get("h") || "";
        const headers = { ...DEFAULT_HLS_HEADERS, ...decodeHlsHeaders(headerParam) };
        try {
          const upstream = await fetch(target, { headers, redirect: "follow", signal: AbortSignal.timeout(14e3) });
          const text = await upstream.text();
          if (!upstream.ok || !text.includes("#EXTM3U")) return sendText(res, 502, `HLS upstream error ${upstream.status}`);
          const rewritten = rewriteHlsPlaylist(text, upstream.url || target, headerParam);
          return sendText(res, 200, rewritten, "application/vnd.apple.mpegurl");
        } catch (error) {
          return sendText(res, 502, `HLS fetch failed: ${error?.message || error}`);
        }
      }
      async function serveHlsSegment(req, res, url, ext) {
        const target = url.searchParams.get("u");
        if (!target || !/^https?:\/\//.test(target)) return sendText(res, 400, "missing segment url");
        const headerParam = url.searchParams.get("h") || "";
        const headers = { ...DEFAULT_HLS_HEADERS, ...decodeHlsHeaders(headerParam) };
        if (req.headers.range) headers.Range = req.headers.range;
        try {
          const upstream = await fetch(target, { headers, redirect: "follow", signal: AbortSignal.timeout(25e3) });
          if (!upstream.ok) return sendText(res, upstream.status, `segment upstream error ${upstream.status}`);
          const typeByExt = { ts: "video/mp2t", m4s: "video/iso.segment", mp4: "video/mp4", key: upstream.headers.get("content-type") || "application/octet-stream" };
          const outHeaders = { "Content-Type": typeByExt[ext] || upstream.headers.get("content-type") || "application/octet-stream", "Cache-Control": "public, max-age=300" };
          for (const h of ["content-length", "content-range", "accept-ranges", "last-modified", "etag"]) if (upstream.headers.get(h)) outHeaders[h] = upstream.headers.get(h);
          setCors(res);
          res.writeHead(upstream.status, outHeaders);
          if (req.method === "HEAD" || !upstream.body) return res.end();
          Readable.fromWeb(upstream.body).on("error", () => {
            try {
              res.end();
            } catch {
            }
          }).pipe(res);
        } catch (error) {
          return sendText(res, 502, `segment fetch failed: ${error?.message || error}`);
        }
      }
      function upstreamBase(upstream) {
        return upstream.manifestUrl.replace(/\/manifest\.json(?:\?.*)?$/, "");
      }
      var sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
      function isRateLimitPlaceholder(streams) {
        if (!Array.isArray(streams) || streams.length !== 1) return false;
        const s = streams[0];
        return /rate.?limit/i.test(`${s.title || ""} ${s.name || ""}`) || /^\[🐢\]/.test(String(s.name || ""));
      }
      var endpointCooldown = /* @__PURE__ */ new Map();
      function upstreamEndpointBases(upstream) {
        const list = [upstreamBase(upstream), ...(upstream.backupManifestUrls || []).map((u) => String(u).replace(/\/manifest\.json(?:\?.*)?$/, "").replace(/\/$/, ""))];
        return [...new Set(list.filter(Boolean))];
      }
      function pickUpstreamEndpoint(endpoints) {
        const now = Date.now();
        const ready = endpoints.filter((base) => (endpointCooldown.get(base) || 0) <= now);
        if (ready.length) return ready[0];
        return endpoints.slice().sort((a, b) => (endpointCooldown.get(a) || 0) - (endpointCooldown.get(b) || 0))[0];
      }
      async function fetchMergedUpstreamEndpoints(upstream, type, id) {
        const started = Date.now();
        const endpoints = upstreamEndpointBases(upstream);
        const timeoutMs = Number(upstream.attemptTimeoutMs || upstream.probeTimeoutMs || 9e3);
        const path2 = `/stream/${encodeURIComponent(type)}/${encodeURIComponent(id)}.json`;
        const results = await Promise.all(endpoints.map(async (base, idx) => {
          stats.upstreamCalls++;
          try {
            const res = await fetch(`${base}${path2}`, {
              headers: { Accept: "application/json", "User-Agent": "DeutschUltraAddon/1.1" },
              signal: AbortSignal.timeout(idx === 0 ? timeoutMs : Math.min(timeoutMs, 7500))
            });
            if (res.status === 429 || res.status === 502 || res.status === 503 || res.status === 504) {
              try {
                await res.body?.cancel();
              } catch {
              }
              endpointCooldown.set(base, Date.now() + 3e4);
              return { base, streams: [], error: `HTTP ${res.status}` };
            }
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            const json = await res.json();
            const streams = Array.isArray(json.streams) ? json.streams : [];
            if (isRateLimitPlaceholder(streams)) {
              endpointCooldown.set(base, Date.now() + 45e3);
              return { base, streams: [], error: "public-rate-limit" };
            }
            return { base, streams, error: null };
          } catch (error) {
            endpointCooldown.set(base, Date.now() + 15e3);
            return { base, streams: [], error: error?.message || String(error) };
          }
        }));
        const merged = [];
        const seen = /* @__PURE__ */ new Set();
        for (const r of results) {
          for (const s of r.streams) {
            const key = s?.behaviorHints?.bingeGroup || s?.behaviorHints?.filename || s?.infoHash || s?.url;
            if (key && seen.has(key)) continue;
            if (key) seen.add(key);
            merged.push(s);
          }
        }
        const errors = results.map((r) => r.error).filter(Boolean);
        if (!merged.length) stats.upstreamErrors++;
        return { streams: merged, latencyMs: Date.now() - started, error: merged.length ? null : errors[0] || "unknown", attempts: endpoints.length, mergedEndpoints: results.map((r) => ({ host: new URL(r.base).host, streams: r.streams.length, error: r.error })) };
      }
      async function fetchUpstream(upstream, type, id) {
        if (upstream.builtin === "scene-rd") return fetchSceneRdStreams(type, id);
        if (upstream.backupManifestUrls?.length && (upstream.id === "stremthru" || upstream.id === "comet")) return fetchMergedUpstreamEndpoints(upstream, type, id);
        const endpoints = upstreamEndpointBases(upstream);
        const hasBackups = endpoints.length > 1;
        const started = Date.now();
        const overallDeadline = started + Number(upstream.timeoutMs || config.filter?.perUpstreamTimeoutMs || 18e3);
        const maxAttempts = Math.max(Number(upstream.retries ?? config.filter?.upstreamRetries ?? 3), hasBackups ? endpoints.length + 1 : 1);
        const attemptTimeoutMs = Number(upstream.attemptTimeoutMs || 9e3);
        let lastError = null;
        let attempts = 0;
        for (let attempt = 0; attempt < maxAttempts; attempt++) {
          attempts++;
          stats.upstreamCalls++;
          const base = pickUpstreamEndpoint(endpoints);
          const url = `${base}/stream/${encodeURIComponent(type)}/${encodeURIComponent(id)}.json`;
          try {
            const remaining = Math.max(1500, overallDeadline - Date.now());
            const res = await fetch(url, {
              headers: { Accept: "application/json", "User-Agent": "DeutschUltraAddon/1.1" },
              signal: AbortSignal.timeout(Math.min(remaining, attemptTimeoutMs))
            });
            const retryAfter = Number(res.headers.get("retry-after")) || 0;
            if (res.status === 429 || res.status === 502 || res.status === 503 || res.status === 504) {
              lastError = `HTTP ${res.status}`;
              try {
                await res.body?.cancel();
              } catch {
              }
              endpointCooldown.set(base, Date.now() + 3e4);
              const wait = hasBackups ? 250 : Math.min(7e3, Math.max(retryAfter * 1e3, 1200 * (attempt + 1)));
              if (attempt < maxAttempts - 1 && Date.now() + wait < overallDeadline) {
                await sleep(wait);
                continue;
              }
              throw new Error(lastError);
            }
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            const json = await res.json();
            const streams = Array.isArray(json.streams) ? json.streams : [];
            if (isRateLimitPlaceholder(streams)) {
              lastError = "public-rate-limit";
              endpointCooldown.set(base, Date.now() + 45e3);
              const wait = hasBackups ? 200 : Math.min(6500, 1500 * (attempt + 1));
              if (attempt < maxAttempts - 1 && Date.now() + wait < overallDeadline) {
                await sleep(wait);
                continue;
              }
              return { streams: [], latencyMs: Date.now() - started, error: "public-rate-limit", attempts };
            }
            return { streams, latencyMs: Date.now() - started, error: null, attempts };
          } catch (error) {
            lastError = error?.message || String(error);
            if (hasBackups) endpointCooldown.set(base, Date.now() + 15e3);
            if (attempt < maxAttempts - 1) {
              const wait = hasBackups ? 200 : Math.min(5e3, 900 * (attempt + 1));
              if (Date.now() + wait < overallDeadline) {
                await sleep(wait);
                continue;
              }
            }
          }
        }
        stats.upstreamErrors++;
        return { streams: [], latencyMs: Date.now() - started, error: lastError || "unknown", attempts };
      }
      async function mapLimit(items, limit, fn) {
        const results = new Array(items.length);
        let next = 0;
        async function worker() {
          while (true) {
            const i = next++;
            if (i >= items.length) return;
            results[i] = await fn(items[i], i);
          }
        }
        await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
        return results;
      }
      function rememberProbe(url, probe) {
        validationCache.set(url, probe);
        if (validationCache.size > 1500) {
          for (const [k, v] of [...validationCache.entries()].sort((a, b) => a[1].expires - b[1].expires).slice(0, 250)) validationCache.delete(k);
        }
        return probe;
      }
      async function probeMediaFusionStream(url) {
        const now = Date.now();
        const cached = validationCache.get(url);
        if (cached && cached.expires > now) return cached;
        validationStats.checked++;
        const probe = { ready: false, reason: "unknown", expires: now + 10 * 60 * 1e3 };
        let res = null;
        let uncertain = false;
        let lastError = null;
        for (let attempt = 0; attempt < 2; attempt++) {
          try {
            res = await fetch(url, {
              redirect: "manual",
              headers: { Range: "bytes=0-0", "User-Agent": "Mozilla/5.0" },
              signal: AbortSignal.timeout(3500)
            });
            if (res.status === 429 || res.status >= 500) {
              lastError = `http-${res.status}`;
              try {
                await res.body?.cancel();
              } catch {
              }
              if (attempt === 0) {
                await sleep(400);
                continue;
              }
              uncertain = true;
              break;
            }
            break;
          } catch (error) {
            lastError = `probe-error:${error?.code || error?.name || "error"}`;
            uncertain = true;
            break;
          }
        }
        const location = res?.headers?.get?.("location") || "";
        if (res && !uncertain) {
          probe.resolvedUrl = location ? new URL(location, url).toString() : res.url || url;
          if (res.status >= 300 && res.status < 400 && location) {
            if (/slate\.elfhosted\.com|slate\.m3u8|still\+downloading|not-cached/i.test(location)) {
              probe.ready = false;
              probe.reason = "slate-not-cached";
            } else if (/real-debrid\.com/i.test(location)) {
              probe.ready = true;
              probe.reason = "real-debrid-direct";
            } else {
              probe.ready = true;
              probe.reason = `redirect:${new URL(location, url).host}`;
            }
          } else if (res.status === 200 || res.status === 206) {
            probe.ready = true;
            probe.reason = "direct";
          } else {
            probe.ready = false;
            probe.reason = `http-${res.status}`;
            if (res.status === 404 || res.status === 410) probe.expires = now + 2 * 60 * 1e3;
          }
          try {
            await res.body?.cancel();
          } catch {
          }
        }
        if (uncertain) {
          probe.ready = false;
          probe.uncertain = true;
          probe.reason = lastError || "uncertain";
          probe.expires = now + 30 * 1e3;
        }
        if (probe.ready) validationStats.ready++;
        else if (probe.reason === "slate-not-cached") validationStats.slateRejected++;
        else validationStats.errors++;
        return rememberProbe(url, probe);
      }
      async function probeDebridRedirect(upstream, url, depth = 0) {
        const now = Date.now();
        const cached = validationCache.get(url);
        if (cached && cached.expires > now) return cached;
        if (upstream.id === "mediafusion") return probeMediaFusionStream(url);
        validationStats.checked++;
        let probe = { ready: false, reason: "unknown", expires: now + 10 * 60 * 1e3 };
        let uncertain = false;
        let res = null;
        let lastError = null;
        for (let attempt = 0; attempt < 2; attempt++) {
          try {
            res = await fetch(url, {
              redirect: "manual",
              headers: { Range: "bytes=0-0", "User-Agent": "Mozilla/5.0", Accept: "*/*" },
              signal: AbortSignal.timeout(Number(upstream.probeTimeoutMs || 8e3))
            });
            if (res.status === 429 || res.status >= 500) {
              lastError = `http-${res.status}`;
              try {
                await res.body?.cancel();
              } catch {
              }
              if (attempt === 0) {
                await sleep(600);
                continue;
              }
              uncertain = true;
              break;
            }
            break;
          } catch (error) {
            lastError = `probe-error:${error?.code || error?.name || "error"}`;
            if (attempt === 0) {
              await sleep(400);
              continue;
            }
            uncertain = true;
            break;
          }
        }
        const location = res?.headers?.get?.("location") || "";
        const absLocation = location ? new URL(location, url).toString() : "";
        const locationHost = absLocation ? new URL(absLocation).host : "";
        const isPlaceholder = /\/videos\/|failed_[a-z0-9_]+_v\d+\.mp4|slate\.elfhosted\.com|slate\.m3u8|still\+downloading|not-cached|blocked_access/i.test(absLocation);
        if (res && !uncertain) {
          probe.resolvedUrl = location ? absLocation : res.url || url;
          if (res.status >= 300 && res.status < 400 && location) {
            if (isPlaceholder) {
              probe.ready = false;
              probe.reason = "placeholder";
            } else if (/real-debrid\.com$/i.test(locationHost)) {
              probe.ready = true;
              probe.reason = "real-debrid-direct";
            } else {
              probe.ready = true;
              probe.reason = `redirect:${locationHost}`;
            }
          } else if (res.status === 200 || res.status === 206) {
            const ct = res.headers.get("content-type") || "";
            const finalUrl = res.url || url;
            if (/\/videos\/|failed_/i.test(finalUrl) || /text\/html/i.test(ct)) {
              probe.ready = false;
              probe.reason = "placeholder";
            } else {
              probe.ready = true;
              probe.reason = "direct";
            }
          } else {
            probe.ready = false;
            probe.reason = `http-${res.status}`;
          }
          try {
            await res.body?.cancel();
          } catch {
          }
        }
        if (uncertain) {
          probe.ready = false;
          probe.uncertain = true;
          probe.reason = lastError || "uncertain";
          probe.expires = now + 30 * 1e3;
        } else if (!probe.ready && /^http-(?:404|410)$/.test(probe.reason)) {
          probe.expires = now + 2 * 60 * 1e3;
        } else if (!probe.ready && probe.reason === "placeholder") {
          probe.expires = now + 60 * 1e3;
        }
        if (!probe.ready && !probe.uncertain && probe.reason === "placeholder" && depth === 0) {
          await sleep(450);
          return probeDebridRedirect(upstream, url, depth + 1);
        }
        if (probe.ready) validationStats.ready++;
        else if (probe.reason === "placeholder" || probe.reason === "slate-not-cached") validationStats.slateRejected++;
        else validationStats.errors++;
        return rememberProbe(url, probe);
      }
      var FFPROBE_BIN = process.env.FFPROBE_BIN || "D:\\tools\\ffmpeg\\bin\\ffprobe.exe";
      var audioTrackCache = /* @__PURE__ */ new Map();
      function ffprobeGermanAudioTracks(url) {
        const now = Date.now();
        const cached = audioTrackCache.get(url);
        if (cached && cached.expires > now) return Promise.resolve(cached);
        return new Promise((resolve) => {
          const started = Date.now();
          let out = "", err = "", settled = false, child = null;
          const finish = (result) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            const value = { ...result, ms: Date.now() - started, expires: Date.now() + 30 * 60 * 1e3 };
            audioTrackCache.set(url, value);
            if (audioTrackCache.size > 400) {
              for (const [k, v] of [...audioTrackCache.entries()].sort((a, b) => a[1].expires - b[1].expires).slice(0, 100)) audioTrackCache.delete(k);
            }
            resolve(value);
          };
          const timer = setTimeout(() => {
            try {
              child?.kill();
            } catch {
            }
            finish({ hasGerman: false, languages: [], error: "ffprobe-timeout" });
          }, 18e3);
          try {
            child = spawn(FFPROBE_BIN, ["-v", "error", "-show_entries", "stream=codec_type:stream_tags=language,title", "-of", "json", "-rw_timeout", "12000000", url], { windowsHide: true });
            child.stdout.on("data", (d) => {
              out += d.toString();
              if (out.length > 2e5) out = out.slice(0, 2e5);
            });
            child.stderr.on("data", (d) => {
              err += d.toString();
              if (err.length > 2e3) err = err.slice(-2e3);
            });
            child.on("error", (e) => finish({ hasGerman: false, languages: [], error: e.message }));
            child.on("close", () => {
              const languages = [], titles = [];
              try {
                const parsed = JSON.parse(out || "{}");
                for (const s of parsed.streams || []) {
                  if (s.codec_type !== "audio") continue;
                  const lang = String(s.tags?.language || "").toLowerCase();
                  if (lang) languages.push(lang);
                  const title = String(s.tags?.title || "").toLowerCase();
                  if (title) titles.push(title);
                }
              } catch {
              }
              const hasGerman = languages.some((l) => /^(ger|deu|de|german|deutsch)$/.test(l)) || titles.some((t) => /german|deutsch/.test(t));
              finish({ hasGerman, languages: [...new Set(languages)], audioTitles: titles.slice(0, 8), error: hasGerman ? null : err.slice(0, 160) || "no-german-audio-track" });
            });
          } catch (e) {
            finish({ hasGerman: false, languages: [], error: e.message });
          }
        });
      }
      async function verifyGermanAudioProbe(probe, _playbackUrl) {
        if (!probe || !probe.ready) return probe;
        const target = probe.resolvedUrl || "";
        if (!target) return { ...probe, ready: false, reason: "no-resolved-url", deVerifiedAudio: false };
        let host = "";
        try {
          host = new URL(target).host;
        } catch {
        }
        if (!/real-debrid\.com$/i.test(host)) return { ...probe, ready: false, reason: `audio-probe-non-rd:${host}`, deVerifiedAudio: false };
        const audio = await ffprobeGermanAudioTracks(target);
        if (!audio.hasGerman) return { ...probe, ready: false, reason: "no-german-audio-track", deVerifiedAudio: false, audioLanguages: audio.languages || [], audioError: audio.error || null };
        return { ...probe, ready: true, reason: "real-debrid-direct+german-audio", deVerifiedAudio: true, audioLanguages: audio.languages, audioTitles: audio.audioTitles || [] };
      }
      async function validatePlayableCandidates(upstream, response, effectiveConfig) {
        if (upstream.kind === "http") return { response, validation: null };
        if (!response || !Array.isArray(response.streams) || !response.streams.length) return { response, validation: null };
        if (effectiveConfig.filter?.validateStreams === false) return { response, validation: null };
        const evaluated = response.streams.map((raw) => ({ raw, ev: evaluateStream(upstream, raw, effectiveConfig, { verifyMulti4k: true }) })).filter((x) => x.ev.ok);
        if (!evaluated.length) return { response, validation: { candidates: 0, ready: 0, rejectedPlaceholder: 0 } };
        const normalCandidates = evaluated.filter((x) => x.ev.meta.germanEvidence !== "multi-unverified");
        const uncertainMulti = evaluated.filter((x) => x.ev.meta.germanEvidence === "multi-unverified").sort((a, b) => b.ev.meta.score - a.ev.meta.score).slice(0, 8);
        const candidates = [...normalCandidates.slice(0, 24), ...uncertainMulti].slice(0, 32);
        const checked = await mapLimit(candidates, 8, async ({ raw, ev }) => {
          let probe = await probeDebridRedirect(upstream, raw.url);
          if (probe.ready && ev.meta.germanEvidence === "multi-unverified") probe = await verifyGermanAudioProbe(probe, raw.url);
          return { raw, ev, probe };
        });
        const ready = checked.filter((x) => x.probe.ready);
        const uncertain = checked.filter((x) => !x.probe.ready && x.probe.uncertain);
        const confirmedBad = checked.filter((x) => !x.probe.ready && !x.probe.uncertain);
        const keep = ready.length ? ready : uncertain;
        const allowedUrls = new Set(keep.map((x) => x.raw.url));
        const candidateUrls = new Set(candidates.map((x) => x.raw.url));
        const confirmedAudioUrls = new Set(ready.filter((x) => x.ev.meta.germanEvidence === "multi-unverified" && x.probe.deVerifiedAudio).map((x) => x.raw.url));
        const filtered = response.streams.filter((raw) => !candidateUrls.has(raw.url) || allowedUrls.has(raw.url)).map((raw) => confirmedAudioUrls.has(raw.url) ? { ...raw, _deVerifiedAudio: true } : raw);
        return {
          response: { ...response, streams: filtered },
          validation: {
            candidates: candidates.length,
            ready: ready.length,
            keptUncertain: ready.length ? 0 : uncertain.length,
            rejectedPlaceholder: confirmedBad.length + (ready.length ? uncertain.length : 0),
            audioVerified: confirmedAudioUrls.size
          }
        };
      }
      async function getStreams(type, id, sourceFilter = null) {
        const sourceKey = sourceFilter ? [...sourceFilter].sort().join(",") : "all";
        const key = `${type}|${id}|${sourceKey}|${baseUrl()}`;
        const now = Date.now();
        const cached = cache.get(key);
        if (cached && cached.expires > now) {
          stats.cacheHits++;
          return { ...cached.value, cached: true };
        }
        const allUpstreams = config.upstreams.filter((u) => u.enabled !== false);
        if (!allUpstreams.some((u) => u.id === "btdig")) {
          const sceneStore = loadSceneRdStore();
          if (sceneStore && Object.keys(sceneStore.entries || {}).length) {
            allUpstreams.push({
              id: "btdig",
              name: "BTDig Scene (RD)",
              shortName: "BTDig RD",
              languageFiltered: false,
              enabled: true,
              builtin: "scene-rd",
              probeTimeoutMs: 8e3
            });
          }
        }
        const forcedFallbackOnly = !!sourceFilter && sourceFilter.size > 0 && [...sourceFilter].every((sid) => allUpstreams.some((u) => u.id === sid && u.fallbackOnly));
        const primary = allUpstreams.filter((u) => sourceFilter ? !forcedFallbackOnly && sourceFilter.has(u.id) : !u.fallbackOnly);
        const fallback = allUpstreams.filter((u) => u.fallbackOnly && (!sourceFilter || sourceFilter.has(u.id)) && !primary.includes(u));
        const started = Date.now();
        const fetchedResponses = {};
        const settled = await Promise.all(primary.map(async (upstream) => [upstream.id, await fetchUpstream(upstream, type, id)]));
        for (const [k, v] of settled) fetchedResponses[k] = v;
        const validationByUpstream = {};
        for (const upstream of primary) {
          if (upstream.kind === "http") continue;
          const validated = await validatePlayableCandidates(upstream, fetchedResponses[upstream.id], config);
          fetchedResponses[upstream.id] = validated.response;
          if (validated.validation) validationByUpstream[upstream.id] = validated.validation;
        }
        for (const upstream of primary) {
          if (upstream.kind === "http" && fetchedResponses[upstream.id]) {
            fetchedResponses[upstream.id] = { ...fetchedResponses[upstream.id], streams: (fetchedResponses[upstream.id].streams || []).map(proxyWebStream) };
          }
        }
        let built = buildStreams(primary, fetchedResponses, config);
        let usedFallback = false;
        const webFallbackBelowRd = Number(config.filter?.webFallbackBelowRd?.[type] ?? (type === "series" ? 4 : 0));
        const wantsFallback = built.streams.length === 0 || type === "series" && built.streams.length < webFallbackBelowRd;
        if (wantsFallback && fallback.length && (!sourceFilter || forcedFallbackOnly)) {
          usedFallback = true;
          const primaryDiag = built.diagnostics;
          const manualStreams = loadManualStreams(id);
          const webUpstream = fallback.find((u) => u.id === "webstreamr");
          let fallbackBuilt = null;
          if (webUpstream && Object.prototype.hasOwnProperty.call(DIRECT_WEB, id)) {
            const direct = await resolveDirectWebStreams(id);
            let directStreams = direct.streams || [];
            let usedStaticOnly = false;
            if (!directStreams.length && manualStreams.length) {
              directStreams = manualStreams;
              usedStaticOnly = true;
            }
            fallbackBuilt = buildStreams(fallback, { webstreamr: { streams: directStreams.map(proxyWebStream), latencyMs: 0, error: null } }, config);
            fallbackBuilt.diagnostics.directDynamic = !usedStaticOnly && direct.usedDynamic;
            fallbackBuilt.diagnostics.directErrors = direct.errors || [];
            fallbackBuilt.diagnostics.upstreams = {
              ...primaryDiag.upstreams,
              webstreamr: { raw: directStreams.length, kept: fallbackBuilt.streams.length, rejected: {}, latencyMs: 0, error: null, directResolver: true, hosts: direct.hostCount || 0, errors: direct.errors || [] }
            };
          } else {
            const fallbackToQuery = fallback.map((u) => u.id === "webstreamr" && manualStreams.length ? { ...u, timeoutMs: 6500, attemptTimeoutMs: 5e3, retries: 1 } : u);
            const autoPromise = resolveAutoFilmpalastStreams(type, id).catch((e) => ({ streams: [], errors: [e.message], usedDynamic: false, hostCount: 0 }));
            const fallbackSettled = await Promise.all(fallbackToQuery.map(async (upstream) => [upstream.id, await fetchUpstream(upstream, type, id)]));
            const auto = await autoPromise;
            const fallbackResponses = Object.fromEntries(fallbackSettled);
            for (const [k, v] of fallbackSettled) fetchedResponses[k] = v;
            if (webUpstream && fallbackResponses.webstreamr) {
              const liveStreams = fallbackResponses.webstreamr.streams || [];
              fallbackResponses.webstreamr = { ...fallbackResponses.webstreamr, streams: [...auto.streams || [], ...liveStreams] };
            }
            for (const upstream of fallback) {
              if (upstream.kind === "http" && fallbackResponses[upstream.id]) {
                fallbackResponses[upstream.id] = { ...fallbackResponses[upstream.id], streams: (fallbackResponses[upstream.id].streams || []).map(proxyWebStream) };
              }
            }
            fallbackBuilt = buildStreams(fallback, fallbackResponses, config);
            fallbackBuilt.diagnostics.autoFilmpalast = { pageUrl: auto.pageUrl || null, hosts: auto.hostCount || 0, raw: (auto.streams || []).length, usedDynamic: !!auto.usedDynamic, errors: auto.errors || [] };
            if (fallbackBuilt.streams.length === 0 && manualStreams.length && webUpstream) {
              const manualBuilt = buildStreams([webUpstream], { webstreamr: { streams: manualStreams.map(proxyWebStream), latencyMs: 0, error: null } }, config);
              if (manualBuilt.streams.length) {
                fallbackBuilt = manualBuilt;
                fallbackBuilt.diagnostics.manualFallback = true;
                fallbackBuilt.diagnostics.upstreams = { ...primaryDiag.upstreams, webstreamr: { raw: manualStreams.length, kept: manualBuilt.streams.length, rejected: {}, latencyMs: 0, error: null, manualFallback: true } };
              }
            }
            fallbackBuilt.diagnostics.upstreams = { ...primaryDiag.upstreams, ...fallbackBuilt.diagnostics.upstreams };
          }
          fallbackBuilt.diagnostics.fallbackTriggered = true;
          fallbackBuilt.diagnostics.primaryRaw = primaryDiag.totalRaw;
          fallbackBuilt.diagnostics.rejected = { ...primaryDiag.rejected, ...fallbackBuilt.diagnostics.rejected };
          const primaryCount = built.streams.length;
          if (primaryCount > 0) {
            const webStreams = fallbackBuilt.streams;
            if (!webStreams.length) {
              fallbackBuilt = { ...built, diagnostics: { ...built.diagnostics, webFallbackAttempted: true } };
              usedFallback = false;
            } else {
              const maxResults = Math.max(1, Number(config.filter?.maxResults || 60));
              const mergedItems = [...built.items, ...fallbackBuilt.items].sort((a, b) => b.meta.score - a.meta.score || a.meta.releaseName.localeCompare(b.meta.releaseName)).slice(0, maxResults);
              fallbackBuilt.streams = mergedItems.map((x) => x.stream);
              fallbackBuilt.items = mergedItems;
              fallbackBuilt.diagnostics.fallbackMerged = true;
              fallbackBuilt.diagnostics.primaryKept = primaryCount;
              fallbackBuilt.diagnostics.totalAccepted = mergedItems.length;
            }
          }
          built = fallbackBuilt;
        }
        const upstreamErrors = Object.values(fetchedResponses).some((r) => r?.error);
        const value = {
          streams: built.streams,
          diagnostics: { ...built.diagnostics, validation: validationByUpstream, usedFallback, totalMs: Date.now() - started },
          cached: false
        };
        const fallbackDelivered = !!(built.diagnostics?.fallbackTriggered && built.streams.length > 0);
        const rdCandidatesAllRejected = usedFallback && Object.values(validationByUpstream).some((v) => Number(v?.candidates || 0) > 0 && Number(v?.ready || 0) === 0);
        const ttl = upstreamErrors && !fallbackDelivered ? 60 * 1e3 : usedFallback ? rdCandidatesAllRejected ? 60 * 1e3 : 10 * 60 * 1e3 : Number(config.cacheTtlMs || 5 * 60 * 1e3);
        cache.set(key, { expires: now + ttl, value });
        if (cache.size > 400) {
          for (const [k] of [...cache.entries()].sort((a, b) => a[1].expires - b[1].expires).slice(0, 100)) cache.delete(k);
        }
        stats.filteredStreams += built.streams.length;
        stats.lastRequest = { at: (/* @__PURE__ */ new Date()).toISOString(), type, id, returned: built.streams.length, totalMs: value.diagnostics.totalMs, fallback: usedFallback, upstreams: value.diagnostics.upstreams };
        return value;
      }
      function logo() {
        return `<svg xmlns="http://www.w3.org/2000/svg" width="256" height="256" viewBox="0 0 256 256">
<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#111827"/><stop offset="1" stop-color="#0b1220"/></linearGradient></defs>
<rect width="256" height="256" rx="44" fill="url(#g)"/>
<rect x="20" y="48" width="216" height="150" rx="22" fill="#000" stroke="#facc15" stroke-width="6"/>
<rect x="46" y="80" width="164" height="28" fill="#000"/>
<rect x="46" y="136" width="164" height="28" fill="#dd0000"/>
<rect x="46" y="108" width="164" height="28" fill="#ffce00"/>
<text x="128" y="234" text-anchor="middle" font-family="Segoe UI, Arial, sans-serif" font-weight="800" font-size="29" fill="#fff">DEUTSCH <tspan fill="#facc15">ULTRA</tspan></text>
<circle cx="205" cy="56" r="20" fill="#2563eb"/><path d="M196 57l7 7 12-14" stroke="#fff" stroke-width="4.5" fill="none" stroke-linecap="round" stroke-linejoin="round"/>
</svg>`;
      }
      function vpnPoster() {
        return `<svg xmlns="http://www.w3.org/2000/svg" width="400" height="600" viewBox="0 0 400 600">
<defs>
<linearGradient id="bg" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#07111f"/><stop offset="0.55" stop-color="#0e1b33"/><stop offset="1" stop-color="#111827"/></linearGradient>
<radialGradient id="glow" cx="50%" cy="36%" r="55%"><stop offset="0" stop-color="#2563eb" stop-opacity="0.55"/><stop offset="1" stop-color="#2563eb" stop-opacity="0"/></radialGradient>
<linearGradient id="shield" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#60a5fa"/><stop offset="1" stop-color="#1d4ed8"/></linearGradient>
</defs>
<rect width="400" height="600" rx="28" fill="url(#bg)"/>
<rect width="400" height="600" rx="28" fill="url(#glow)"/>
<g opacity="0.16" stroke="#93c5fd" stroke-width="1"><path d="M0 110h400M0 180h400M0 250h400M0 320h400M0 390h400M0 460h400M0 530h400"/><path d="M60 0v600M140 0v600M220 0v600M300 0v600M380 0v600"/></g>
<text x="200" y="66" text-anchor="middle" font-family="Segoe UI, Arial, sans-serif" font-weight="800" font-size="26" letter-spacing="5" fill="#93c5fd">DEUTSCH ULTRA</text>
<path d="M200 108l92 33v78c0 66-37 115-92 143-55-28-92-77-92-143v-78l92-33z" fill="url(#shield)" stroke="#bfdbfe" stroke-width="5"/>
<path d="M200 134l66 24v61c0 48-26 84-66 107-40-23-66-59-66-107v-61l66-24z" fill="#0b1f45" opacity="0.85"/>
<path d="M200 206l-27 18v-20c0-17 12-30 27-30s27 13 27 30v20l-27-18z" fill="#facc15"/>
<rect x="160" y="218" width="80" height="62" rx="12" fill="#facc15"/><circle cx="200" cy="244" r="9" fill="#0b1f45"/><rect x="196" y="247" width="8" height="19" rx="4" fill="#0b1f45"/>
<text x="200" y="438" text-anchor="middle" font-family="Segoe UI, Arial, sans-serif" font-weight="800" font-size="45" fill="#ffffff">NORDLYNX</text>
<text x="200" y="476" text-anchor="middle" font-family="Segoe UI, Arial, sans-serif" font-weight="600" font-size="20" letter-spacing="3" fill="#93c5fd">WIREGUARD VPN \xB7 AUTO-CONNECT</text>
<rect x="74" y="508" width="252" height="46" rx="23" fill="#16a34a" opacity="0.18" stroke="#22c55e" stroke-width="2"/>
<circle cx="104" cy="531" r="8" fill="#22c55e"/><text x="122" y="538" font-family="Segoe UI, Arial, sans-serif" font-weight="700" font-size="21" fill="#dcfce7">VPN STATUS &amp; STEUERUNG</text>
</svg>`;
      }
      function vpnBg() {
        return `<svg xmlns="http://www.w3.org/2000/svg" width="1280" height="720" viewBox="0 0 1280 720">
<defs><linearGradient id="b" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#050b16"/><stop offset="0.5" stop-color="#0c1a33"/><stop offset="1" stop-color="#111827"/></linearGradient><radialGradient id="r" cx="72%" cy="28%" r="50%"><stop offset="0" stop-color="#2563eb" stop-opacity="0.55"/><stop offset="1" stop-color="#2563eb" stop-opacity="0"/></radialGradient></defs>
<rect width="1280" height="720" fill="url(#b)"/><rect width="1280" height="720" fill="url(#r)"/>
<g opacity="0.14" stroke="#60a5fa" stroke-width="1"><path d="M0 120h1280M0 240h1280M0 360h1280M0 480h1280M0 600h1280"/><path d="M160 0v720M320 0v720M480 0v720M640 0v720M800 0v720M960 0v720M1120 0v720"/></g>
<text x="70" y="640" font-family="Segoe UI, Arial, sans-serif" font-weight="800" font-size="56" fill="#ffffff" opacity="0.92">NORDLYNX <tspan fill="#60a5fa">WIREGUARD</tspan></text>
</svg>`;
      }
      function iosBg() {
        return `<svg xmlns="http://www.w3.org/2000/svg" width="1280" height="720" viewBox="0 0 1280 720">
<defs><linearGradient id="b" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#050b16"/><stop offset="0.5" stop-color="#0c1a33"/><stop offset="1" stop-color="#111827"/></linearGradient><radialGradient id="r" cx="72%" cy="28%" r="50%"><stop offset="0" stop-color="#2563eb" stop-opacity="0.55"/><stop offset="1" stop-color="#2563eb" stop-opacity="0"/></radialGradient></defs>
<rect width="1280" height="720" fill="url(#b)"/><rect width="1280" height="720" fill="url(#r)"/>
<g opacity="0.14" stroke="#60a5fa" stroke-width="1"><path d="M0 120h1280M0 240h1280M0 360h1280M0 480h1280M0 600h1280"/><path d="M160 0v720M320 0v720M480 0v720M640 0v720M800 0v720M960 0v720M1120 0v720"/></g>
<text x="70" y="640" font-family="Segoe UI, Arial, sans-serif" font-weight="800" font-size="56" fill="#ffffff" opacity="0.92">DEUTSCH <tspan fill="#60a5fa">ULTRA 4K</tspan></text>
</svg>`;
      }
      function iosConfigurePage() {
        return `<!doctype html>
<html lang="de"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Deutsch Ultra 4K \xB7 Add-on</title>
<style>
:root{color-scheme:dark;--bg:#070d18;--card:#0e1728;--line:#1e2c44;--txt:#e5edf9;--muted:#8ea3c2;--blue:#3b82f6;--green:#22c55e;--red:#ef4444;--yellow:#facc15}
*{box-sizing:border-box}body{margin:0;font-family:"Segoe UI",system-ui,Arial,sans-serif;background:radial-gradient(1200px 600px at 85% -10%,#143366 0,transparent 60%),linear-gradient(160deg,#050a13,#0a1424 55%,#0b1220);color:var(--txt);min-height:100vh}
.wrap{max-width:1180px;margin:0 auto;padding:34px 22px 70px}
header{display:flex;align-items:center;gap:18px;margin-bottom:26px}.flag{font-size:44px;filter:drop-shadow(0 4px 14px #0008)}h1{font-size:30px;margin:0;letter-spacing:-0.5px}h1 span{color:#60a5fa}.sub{color:var(--muted);margin-top:3px;font-size:14px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:20px}@media(max-width:900px){.grid{grid-template-columns:1fr}}
.card{background:linear-gradient(180deg,rgba(17,29,49,.94),rgba(10,19,34,.94));border:1px solid var(--line);border-radius:20px;padding:24px;box-shadow:0 18px 50px #0006}
.card h2{margin:0 0 16px;font-size:17px;letter-spacing:.4px;display:flex;align-items:center;gap:9px;text-transform:uppercase;color:#b9cbe6}
.status{display:flex;align-items:center;gap:14px;padding:18px;border-radius:16px;background:#081120;border:1px solid #1c2d49;margin-bottom:18px}.dot{width:16px;height:16px;border-radius:50%;box-shadow:0 0 0 6px #22c55e22;flex:0 0 auto}.dot.on{background:var(--green);box-shadow:0 0 0 6px #22c55e22,0 0 24px #22c55e88}.dot.off{background:var(--red);box-shadow:0 0 0 6px #ef444422,0 0 24px #ef444488}.status .big{font-size:21px;font-weight:800}.status .small{color:var(--muted);font-size:13px;margin-top:3px}
.row{display:flex;justify-content:space-between;align-items:center;gap:12px;padding:11px 0;border-bottom:1px solid #142238;font-size:14px}.row:last-child{border-bottom:0}.row .l{color:var(--muted)}.row .r{font-weight:700;text-align:right}
.note{font-size:13px;color:var(--muted);line-height:1.55;margin-top:14px}.btn-row{display:flex;flex-wrap:wrap;gap:10px;margin-top:20px}button{cursor:pointer;border:0;border-radius:12px;padding:12px 16px;font-weight:700;font-size:14px;color:#fff;background:#16243b;border:1px solid #263a59}button:hover{filter:brightness(1.18)}
.pill{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;font-size:12px;font-weight:700;background:#0f233d;border:1px solid #1d3b63;color:#93c5fd}.pill.ok{background:#0d2b1b;border-color:#166534;color:#86efac}.pill.bad{background:#2b0f12;border-color:#7f1d1d;color:#fca5a5}
code{background:#081120;border:1px solid #1b2c45;border-radius:8px;padding:2px 7px;font-size:12px;word-break:break-all}a{color:#7dd3fc}.footer{margin-top:24px;color:#6f85a3;font-size:12px;display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap}
</style></head><body><div class="wrap">
<header><div class="flag">\u{1F1E9}\u{1F1EA}</div><div><h1>Deutsch Ultra 4K <span>\xB7 Add-on</span></h1><div class="sub">Nur deutscher Ton \xB7 nur Real-Debrid \xB7 4K UHD / DV / HDR / BluRay-REMUX zuerst, 1080p als Fallback</div></div></header>
<div class="grid">
  <div class="card">
    <h2>\u26A1 Real-Debrid</h2>
    <div class="status"><div id="dot" class="dot off"></div><div><div id="state" class="big">Pr\xFCfe Status\u2026</div><div id="stateSub" class="small">Status wird geladen</div></div></div>
    <div class="row"><span class="l">Konto</span><span class="r" id="rdUser">\u2013</span></div>
    <div class="row"><span class="l">Status</span><span class="r" id="rdStatus">\u2013</span></div>
    <div class="row"><span class="l">G\xFCltig bis</span><span class="r" id="rdExp">\u2013</span></div>
    <div class="row"><span class="l">Modus</span><span class="r" id="rdMode">RD+ cached \xB7 nur Real-Debrid</span></div>
    <div class="note">Alle Streams kommen direkt \xFCber Real-Debrid (kein P2P, keine Web-Fallbacks).</div>
  </div>
  <div class="card">
    <h2>\u{1F9E9} Add-on</h2>
    <div class="row"><span class="l">Quellen</span><span class="r" id="upstreams">\u2013</span></div>
    <div class="row"><span class="l">Filter</span><span class="r">Nur deutscher Ton \xB7 4K UHD / 1080p \xB7 DV/HDR bevorzugt</span></div>
    <div class="row"><span class="l">Cache</span><span class="r" id="cacheInfo">\u2013</span></div>
    <div class="row"><span class="l">Letzter Stream-Abruf</span><span class="r" id="lastReq">\u2013</span></div>
    <div class="note">Manifest: <code>${baseUrl()}/manifest.json</code><br>In Stremio: <b>Add-ons \u2192 Deutsch Ultra 4K</b>.</div>
    <div class="btn-row"><button onclick="window.location.href='stremio://'">\u25B6 Stremio \xF6ffnen</button></div>
  </div>
</div>
<div class="footer"><span>Deutsch Ultra 4K Add-on v${VERSION}</span><span id="clock"></span></div>
</div>
<script>
const $=id=>document.getElementById(id);
function fmtAge(s){if(s==null)return '\u2013';if(s<60)return 'vor '+s+' s';if(s<3600)return 'vor '+Math.round(s/60)+' Min.';return 'vor '+Math.round(s/3600)+' Std.'}
async function refresh(){try{const r=await fetch('/api/status',{cache:'no-store'});const d=await r.json();render(d);}catch(e){$('dot').className='dot off';$('state').textContent='Add-on nicht erreichbar';$('stateSub').textContent=String(e);}$('clock').textContent='Aktualisiert '+new Date().toLocaleTimeString('de-DE');}
function render(d){
  const rd=d.realDebrid||{};
  $('dot').className='dot '+(rd.ok?'on':'off');
  $('state').textContent=rd.ok?'Add-on bereit':'Real-Debrid nicht erreichbar';
  $('stateSub').textContent='Add-on v'+d.version+' \xB7 '+(d.stats&&d.stats.requests||0)+' Anfragen \xB7 '+(d.cacheEntries??0)+' Cache-Eintr\xE4ge';
  $('rdUser').textContent=rd.username?rd.username+' \xB7 '+(rd.type||''):'\u2013';
  $('rdStatus').innerHTML=rd.ok?'<span class="pill ok">Premium aktiv</span>':'<span class="pill bad">Fehler</span>';
  $('rdExp').textContent=rd.expiration?new Date(rd.expiration).toLocaleDateString('de-DE',{dateStyle:'long'}):'\u2013';
  $('upstreams').textContent=(d.upstreams||[]).map(u=>u.name||u.id).join(' + ')||'\u2013';
  $('cacheInfo').textContent=(d.cacheEntries??'\u2013')+' Eintr\xE4ge \xB7 '+((d.stats&&d.stats.filteredStreams)||0)+' Streams gefiltert';
  const lr=d.stats&&d.stats.lastRequest; $('lastReq').textContent=lr?(lr.type+'/'+lr.id+' \u2192 '+lr.returned+' Streams \xB7 '+lr.totalMs+' ms \xB7 '+new Date(lr.at).toLocaleTimeString('de-DE')):'\u2013';
}
refresh(); setInterval(refresh,5000);
</script></body></html>`;
      }
      function configurePage() {
        if (IOS_EMBEDDED) return iosConfigurePage();
        return `<!doctype html>
<html lang="de"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Deutsch Ultra 4K \xB7 NordLynx VPN Center</title>
<style>
:root{color-scheme:dark;--bg:#070d18;--card:#0e1728;--line:#1e2c44;--txt:#e5edf9;--muted:#8ea3c2;--blue:#3b82f6;--green:#22c55e;--red:#ef4444;--yellow:#facc15}
*{box-sizing:border-box}body{margin:0;font-family:"Segoe UI",system-ui,Arial,sans-serif;background:radial-gradient(1200px 600px at 85% -10%,#143366 0,transparent 60%),linear-gradient(160deg,#050a13,#0a1424 55%,#0b1220);color:var(--txt);min-height:100vh}
.wrap{max-width:1180px;margin:0 auto;padding:34px 22px 70px}
header{display:flex;align-items:center;gap:18px;margin-bottom:26px}.flag{font-size:44px;filter:drop-shadow(0 4px 14px #0008)}h1{font-size:30px;margin:0;letter-spacing:-0.5px}h1 span{color:#60a5fa}.sub{color:var(--muted);margin-top:3px;font-size:14px}
.grid{display:grid;grid-template-columns:1.15fr .85fr;gap:20px}@media(max-width:900px){.grid{grid-template-columns:1fr}}
.card{background:linear-gradient(180deg,rgba(17,29,49,.94),rgba(10,19,34,.94));border:1px solid var(--line);border-radius:20px;padding:24px;box-shadow:0 18px 50px #0006}
.card h2{margin:0 0 16px;font-size:17px;letter-spacing:.4px;display:flex;align-items:center;gap:9px;text-transform:uppercase;color:#b9cbe6}
.status{display:flex;align-items:center;gap:14px;padding:18px;border-radius:16px;background:#081120;border:1px solid #1c2d49;margin-bottom:18px}.dot{width:16px;height:16px;border-radius:50%;box-shadow:0 0 0 6px #22c55e22;flex:0 0 auto}.dot.on{background:var(--green);box-shadow:0 0 0 6px #22c55e22,0 0 24px #22c55e88}.dot.off{background:var(--red);box-shadow:0 0 0 6px #ef444422,0 0 24px #ef444488}.status .big{font-size:21px;font-weight:800}.status .small{color:var(--muted);font-size:13px;margin-top:3px}
.kv{display:grid;grid-template-columns:145px 1fr;gap:9px 14px;font-size:14px}.kv .k{color:var(--muted)}.kv .v{font-weight:600;word-break:break-word}.mono{font-family:Consolas,"Cascadia Mono",monospace}
.btn-row{display:flex;flex-wrap:wrap;gap:10px;margin-top:20px}button{cursor:pointer;border:0;border-radius:12px;padding:12px 16px;font-weight:700;font-size:14px;color:#fff;background:#1e3a8a;transition:.15s}button:hover{filter:brightness(1.18);transform:translateY(-1px)}button:disabled{opacity:.5;cursor:wait;transform:none}button.primary{background:linear-gradient(135deg,#2563eb,#1d4ed8)}button.warn{background:#92400e}button.danger{background:#7f1d1d}button.ghost{background:#16243b;border:1px solid #263a59}
.pill{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;font-size:12px;font-weight:700;background:#0f233d;border:1px solid #1d3b63;color:#93c5fd}.pill.ok{background:#0d2b1b;border-color:#166534;color:#86efac}.pill.bad{background:#2b0f12;border-color:#7f1d1d;color:#fca5a5}
.row{display:flex;justify-content:space-between;align-items:center;gap:12px;padding:11px 0;border-bottom:1px solid #142238;font-size:14px}.row:last-child{border-bottom:0}.row .l{color:var(--muted)}.row .r{font-weight:700;text-align:right}
.note{font-size:13px;color:var(--muted);line-height:1.55;margin-top:14px}.toast{position:fixed;right:22px;bottom:22px;background:#0f2a46;border:1px solid #2563eb;color:#dbeafe;padding:13px 17px;border-radius:13px;box-shadow:0 12px 34px #0008;opacity:0;transform:translateY(12px);transition:.25s;pointer-events:none;max-width:360px}.toast.show{opacity:1;transform:none}
code{background:#081120;border:1px solid #1b2c45;border-radius:8px;padding:2px 7px;font-size:12px;word-break:break-all}a{color:#7dd3fc}.footer{margin-top:24px;color:#6f85a3;font-size:12px;display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap}
</style></head><body><div class="wrap">
<header><div class="flag">\u{1F1E9}\u{1F1EA}</div><div><h1>Deutsch Ultra 4K <span>\xB7 NordLynx VPN Center</span></h1><div class="sub">Nur deutscher Ton \xB7 nur Real-Debrid \xB7 echter NordLynx-WireGuard-Tunnel (ohne NordVPN Windows-App) \xB7 Auto-Connect vor jedem Stream</div></div></header>
<div class="grid">
  <div class="card">
    <h2>\u{1F512} NordLynx VPN</h2>
    <div class="status"><div id="dot" class="dot off"></div><div><div id="vpnState" class="big">Pr\xFCfe Verbindung\u2026</div><div id="vpnSub" class="small">Status wird geladen</div></div></div>
    <div class="kv">
      <div class="k">Server</div><div class="v" id="vServer">\u2013</div>
      <div class="k">Standort</div><div class="v" id="vCity">\u2013</div>
      <div class="k">\xD6ffentliche IP</div><div class="v mono" id="vIp">\u2013</div>
      <div class="k">Netzwerk / ASN</div><div class="v" id="vOrg">\u2013</div>
      <div class="k">Protokoll</div><div class="v">NordLynx (WireGuard) \xB7 UDP 51820</div>
      <div class="k">Tunnel-Dienst</div><div class="v" id="vService">\u2013</div>
      <div class="k">Latenz</div><div class="v" id="vLatency">\u2013</div>
      <div class="k">Zuletzt gepr\xFCft</div><div class="v" id="vUpdated">\u2013</div>
      <div class="k">Letzte Aktion</div><div class="v" id="vAction">\u2013</div>
    </div>
    <div class="btn-row">
      <button class="primary" id="btnConnect" onclick="vpnAction('restart')">\u{1F504} Neu verbinden</button>
      <button class="warn" id="btnRotate" onclick="vpnAction('rotate')">\u26A1 Server wechseln</button>
      <button class="ghost" onclick="refresh()">\u21BB Aktualisieren</button>
      <button class="danger" id="btnDisconnect" onclick="vpnAction('disconnect')">\u23FB Trennen</button>
    </div>
    <div class="note">Der Tunnel startet automatisch mit Windows (Dienst <code>WireGuardTunnel$DeutschUltra</code>, Autostart + Wiederherstellung). Vor jedem Stream pr\xFCft das Add-on den Tunnel und verbindet NordLynx automatisch. Ist die Verbindung getrennt, wird der schnellste empfohlene deutsche Server gew\xE4hlt. Prim\xE4r werden nur deutsche Real-Debrid-Streams angezeigt (4K UHD / Dolby Vision / HDR / BluRay-REMUX / Atmos zuerst); bei Filmen ohne RD-Stream und bei Serien mit wenigen RD-Quellen kommen dynamische deutsche Web-Quellen dazu (Filmpalast, KinoGer/Fsst, Einschalten, MegaKino, SerienStream, VOE, Dood, Vidara, Vidsonic, WebStreamr).</div>
  </div>
  <div>
    <div class="card" style="margin-bottom:20px">
      <h2>\u26A1 Real-Debrid</h2>
      <div class="row"><span class="l">Konto</span><span class="r" id="rdUser">\u2013</span></div>
      <div class="row"><span class="l">Status</span><span class="r" id="rdStatus">\u2013</span></div>
      <div class="row"><span class="l">G\xFCltig bis</span><span class="r" id="rdExp">\u2013</span></div>
      <div class="row"><span class="l">Modus</span><span class="r" id="rdMode">RD+ cached \xB7 Web nur als Fallback</span></div>
    </div>
    <div class="card">
      <h2>\u{1F9E9} Add-on</h2>
      <div class="row"><span class="l">Quellen</span><span class="r" id="upstreams">\u2013</span></div>
      <div class="row"><span class="l">Filter</span><span class="r">Nur deutscher Ton \xB7 4K UHD / 1080p \xB7 DV/HDR bevorzugt</span></div>
      <div class="row"><span class="l">Cache</span><span class="r" id="cacheInfo">\u2013</span></div>
      <div class="row"><span class="l">Letzter Stream-Abruf</span><span class="r" id="lastReq">\u2013</span></div>
      <div class="note">Manifest: <code>${baseUrl()}/manifest.json</code><br>In Stremio: <b>Add-ons \u2192 Deutsch Ultra 4K \xB7 NordLynx</b>. Die VPN-Anbindung erscheint in Stremio unter <b>Discover \u2192 \u{1F512} NordLynx VPN</b>.</div>
      <div class="btn-row"><button class="ghost" onclick="window.location.href='stremio://'">\u25B6 Stremio \xF6ffnen</button></div>
    </div>
  </div>
</div>
<div class="footer"><span>Deutsch Ultra 4K Add-on v${VERSION} \xB7 NordLynx direkt \xFCber den Zugriffstoken (kein NordVPN-App-Abo n\xF6tig)</span><span id="clock"></span></div>
</div><div id="toast" class="toast"></div>
<script>
const $=id=>document.getElementById(id);
let busy=false;
function toast(msg,ms=3500){const t=$('toast');t.textContent=msg;t.classList.add('show');clearTimeout(t._t);t._t=setTimeout(()=>t.classList.remove('show'),ms);}
function fmtDate(v){if(!v)return '\u2013';try{return new Date(v).toLocaleString('de-DE',{dateStyle:'medium',timeStyle:'medium'})}catch{return String(v)}}
function fmtAge(s){if(s==null)return '\u2013';if(s<60)return 'vor '+s+' s';if(s<3600)return 'vor '+Math.round(s/60)+' Min.';return 'vor '+Math.round(s/3600)+' Std.'}
async function refresh(){try{const r=await fetch('/api/status',{cache:'no-store'});const d=await r.json();render(d);}catch(e){$('vpnState').textContent='Add-on nicht erreichbar';$('vpnSub').textContent=String(e);}$('clock').textContent='Aktualisiert '+new Date().toLocaleTimeString('de-DE');}
function render(d){
  const v=d.vpn; const on=!!(v&&v.connected&&v.fresh);
  $('dot').className='dot '+(on?'on':'off');
  $('vpnState').textContent=on?'Verbunden \xB7 NordLynx aktiv':(v&&v.connected?'Verbunden \xB7 Status wird aufgefrischt':'Nicht verbunden');
  $('vpnSub').textContent=on?('Gepr\xFCft '+fmtAge(v.ageSeconds)+' \xB7 Auto-Connect aktiv'):(v&&v.error?v.error:'Auto-Connect wird ausgel\xF6st, sobald ein Stream geladen wird');
  $('vServer').textContent=v&&v.serverName?((v.serverName)+(v.serverHost?' \xB7 '+v.serverHost:'')):'\u2013';
  $('vCity').textContent=v&&v.city?v.city+(v.country?' ('+v.country+')':''):'\u2013';
  $('vIp').textContent=v&&v.ip?v.ip:'\u2013';
  $('vOrg').textContent=v&&v.org?v.org:'\u2013';
  $('vService').textContent=v?((v.tunnelService||'\u2013')+' \xB7 Adapter '+(v.adapter||'\u2013')+' \xB7 Start Automatic'):'\u2013';
  $('vLatency').textContent=v&&v.latencyMs!=null?v.latencyMs+' ms':'\u2013';
  $('vUpdated').textContent=v?fmtDate(v.updatedAt)+' ('+fmtAge(v.ageSeconds)+')':'\u2013';
  $('vAction').textContent=v&&v.lastAction?v.lastAction:'\u2013';
  const rd=d.realDebrid||{}; $('rdUser').textContent=rd.username?rd.username+' \xB7 '+(rd.type||''):'\u2013';
  $('rdStatus').innerHTML=rd.ok?'<span class="pill ok">Premium aktiv</span>':'<span class="pill bad">Fehler</span>';
  $('rdExp').textContent=rd.expiration?new Date(rd.expiration).toLocaleDateString('de-DE',{dateStyle:'long'}):'\u2013';
  $('upstreams').textContent=(d.upstreams||[]).map(u=>u.name||u.id).join(' + ')||'\u2013';
  $('cacheInfo').textContent=(d.cacheEntries??'\u2013')+' Eintr\xE4ge \xB7 '+((d.stats&&d.stats.filteredStreams)||0)+' Streams gefiltert';
  const lr=d.stats&&d.stats.lastRequest; $('lastReq').textContent=lr?(lr.type+'/'+lr.id+' \u2192 '+lr.returned+' Streams \xB7 '+lr.totalMs+' ms \xB7 '+new Date(lr.at).toLocaleTimeString('de-DE')):'\u2013';
}
async function vpnAction(action){
  if(busy)return; busy=true; document.querySelectorAll('.btn-row button').forEach(b=>b.disabled=true);
  const labels={restart:'Verbinde NordLynx neu\u2026',rotate:'Wechsle Server\u2026',disconnect:'Trenne\u2026',connect:'Verbinde\u2026'};
  toast(labels[action]||'Aktion l\xE4uft\u2026',8000);
  try{const r=await fetch('/api/vpn/action?action='+encodeURIComponent(action),{cache:'no-store'});const d=await r.json();render(d.status||d);toast(d.ok?'NordLynx: '+(d.message||'Aktion abgeschlossen'):'Aktion fehlgeschlagen: '+(d.error||d.message||'unbekannt'));}
  catch(e){toast('Fehler: '+e,5000);}
  busy=false; document.querySelectorAll('.btn-row button').forEach(b=>b.disabled=false); refresh();
}
refresh(); setInterval(refresh,5000);
</script></body></html>`;
      }
      function vpnCatalogItem() {
        const v = readVpnStatus();
        const on = !!(v && v.connected && v.fresh);
        return {
          id: "vpn-status",
          type: "other",
          name: "\u{1F512} NordLynx VPN",
          poster: `${baseUrl()}/vpn-poster.svg`,
          posterShape: "square",
          description: on ? `\u{1F7E2} Verbunden \xB7 ${v.serverName || "NordLynx"} \xB7 ${v.ip || ""}` : "\u{1F534} Status pr\xFCfen \xB7 Auto-Connect & Steuerung"
        };
      }
      function vpnMeta() {
        const v = readVpnStatus();
        const active = readActiveServer();
        const on = !!(v && v.connected && v.fresh);
        const lines = [];
        if (on) {
          lines.push("\u{1F7E2} **VERBUNDEN \xB7 NordLynx (WireGuard)**");
          lines.push("");
          lines.push(`\u{1F5A5}\uFE0F Server: ${v.serverName || active?.name || "\u2013"} \xB7 ${v.serverHost || active?.hostname || ""}`);
          lines.push(`\u{1F4CD} Standort: ${v.city || active?.city || "\u2013"} (${v.country || "DE"})`);
          lines.push(`\u{1F310} \xD6ffentliche IP: ${v.ip || "\u2013"}`);
          lines.push(`\u{1F6F0}\uFE0F Netzwerk: ${v.org || "\u2013"}`);
          lines.push(`\u26A1 Latenz: ${v.latencyMs ?? "\u2013"} ms \xB7 Tunnel: ${v.tunnelName || "DeutschUltra"} (${v.tunnelService || "\u2013"})`);
          lines.push(`\u{1F552} Gepr\xFCft: ${new Date(v.updatedAt).toLocaleString("de-DE")}`);
        } else {
          lines.push("\u{1F534} **NICHT VERBUNDEN / WIRD VERBUNDEN**");
          lines.push("");
          lines.push(v?.error ? `\u26A0\uFE0F ${v.error}` : "\u2139\uFE0F Der Tunnelstatus ist veraltet oder getrennt.");
          lines.push("Das Add-on verbindet NordLynx automatisch, sobald ein Film/Stream geladen wird.");
          if (v?.ip) lines.push(`\u{1F310} Aktuelle IP: ${v.ip} \xB7 ${v.org || ""}`);
        }
        lines.push("");
        lines.push("\u{1F512} Echter NordLynx-Tunnel direkt \xFCber WireGuard \u2013 ohne NordVPN Windows-App. Autostart + Auto-Connect vor jedem Stream.");
        lines.push("");
        lines.push("\u{1F447} Aktionen antippen:");
        const links = [
          { name: "\u{1F504} Neu verbinden", category: "NordLynx", url: `${baseUrl()}/vpn/restart?ui=1` },
          { name: "\u26A1 Server wechseln", category: "NordLynx", url: `${baseUrl()}/vpn/rotate?ui=1` },
          { name: "\u23FB Trennen", category: "NordLynx", url: `${baseUrl()}/vpn/disconnect?ui=1` },
          { name: "\u{1F4CA} VPN-Center \xF6ffnen", category: "NordLynx", url: `${baseUrl()}/configure` }
        ];
        return {
          id: "vpn-status",
          type: "other",
          name: "\u{1F512} NordLynx VPN",
          poster: `${baseUrl()}/vpn-poster.svg`,
          posterShape: "square",
          background: `${baseUrl()}/vpn-bg.svg`,
          logo: `${baseUrl()}/vpn-logo.svg`,
          description: lines.join("\n"),
          releaseInfo: on ? "Verbunden \xB7 Auto-Connect aktiv" : "Verbindung wird hergestellt",
          links
        };
      }
      function serveCatalog(res, type, id, extraQuery) {
        if (type === "other" && id === "vpn") return sendJson(res, 200, { metas: [vpnCatalogItem()] });
        const data = loadCatalogs();
        const catalog = data.catalogs.find((c) => c.type === type && c.id === id);
        if (!catalog) return sendJson(res, 404, { error: "catalog not found" });
        const skip = Number(extraQuery.get("skip") || 0);
        const genre = (extraQuery.get("genre") || "").toLowerCase();
        let items = catalog.items || [];
        if (genre) items = items.filter((m) => (m.genres || m.genre || []).some((g) => String(g).toLowerCase() === genre));
        return sendJson(res, 200, { metas: items.slice(skip, skip + 50) });
      }
      async function combinedStatus() {
        const rd = await validateRealDebrid();
        const base = {
          ok: true,
          addon: ADDON_ID,
          version: VERSION,
          uptimeSeconds: Math.round(process.uptime()),
          realDebrid: rd,
          stats,
          validation: validationStats,
          upstreams: config.upstreams.filter((u) => u.enabled !== false).map((u) => ({ id: u.id, name: u.name, shortName: u.shortName, enabled: true })),
          filter: { requireGermanAudio: true, requireRealDebrid: true, allowedResolutions: config.filter?.allowedResolutions || ["4k", "1080p"], maxResults: config.filter?.maxResults || 60 },
          cacheEntries: cache.size,
          manifestUrl: `${baseUrl()}/manifest.json`
        };
        if (!IOS_EMBEDDED) {
          base.vpn = readVpnStatus();
          base.activeServer = readActiveServer();
        }
        return base;
      }
      var server = http.createServer((req, res) => {
        const hostHeader = String(req.headers["x-forwarded-host"] || req.headers.host || "").split(",")[0].trim();
        const protoHeader = String(req.headers["x-forwarded-proto"] || "").split(",")[0].trim();
        let originBase = `http://${HOST}:${PORT}`;
        try {
          const candidate = `${/^https$/i.test(protoHeader) ? "https" : "http"}://${hostHeader || `${HOST}:${PORT}`}`;
          const parsed = new URL(candidate);
          if (/^https?:$/.test(parsed.protocol) && parsed.hostname && !/[\s/]/.test(hostHeader)) originBase = candidate;
        } catch {
        }
        baseUrlStorage.run(originBase, () => handleRequest(req, res));
      });
      async function handleRequest(req, res) {
        if (req.method === "OPTIONS") {
          setCors(res);
          res.writeHead(204);
          return res.end();
        }
        if (req.method !== "GET" && req.method !== "HEAD" && req.method !== "POST") return sendJson(res, 405, { error: "method not allowed" });
        let url;
        try {
          url = new URL(req.url, `http://${HOST}:${PORT}`);
        } catch {
          return sendJson(res, 400, { error: "bad request" });
        }
        const pathname = decodeURIComponent(url.pathname.replace(/\/+$/, "") || "/");
        stats.requests++;
        try {
          if (pathname === "/" || pathname === "/configure") return sendText(res, 200, configurePage(), "text/html; charset=utf-8");
          if (pathname === "/logo.svg") return sendText(res, 200, logo(), "image/svg+xml; charset=utf-8");
          if (pathname === "/bg.svg") return sendText(res, 200, iosBg(), "image/svg+xml; charset=utf-8");
          if (pathname === "/vpn-poster.svg") return sendText(res, 200, vpnPoster(), "image/svg+xml; charset=utf-8");
          if (pathname === "/vpn-bg.svg" || pathname === "/vpn-logo.svg") return sendText(res, 200, vpnBg(), "image/svg+xml; charset=utf-8");
          if (pathname === "/manifest.json") return sendJson(res, 200, buildManifest());
          if (pathname === "/ipad/vpn.mobileconfig" || pathname === "/ipad/NordLynx-iPad.conf") {
            const isMobile = pathname.endsWith(".mobileconfig");
            const file = path.join(WORKSPACE, "apple", isMobile ? "Stremio-Deutsch-Ultra-VPN.mobileconfig" : "NordLynx-iPad.conf");
            try {
              return sendText(res, 200, fs.readFileSync(file, "utf8"), isMobile ? "application/x-apple-aspen-config" : "text/plain; charset=utf-8");
            } catch {
              return sendText(res, 404, "vpn profile not found");
            }
          }
          if (pathname === "/health") return sendJson(res, 200, { ok: true, addon: ADDON_ID, version: VERSION, uptimeSeconds: Math.round(process.uptime()) });
          if (pathname === "/status" || pathname === "/api/status") return sendJson(res, 200, await combinedStatus());
          if (/^\/hls\/(?:master|playlist)\.m3u8$/.test(pathname)) return await serveHlsPlaylist(req, res, url);
          const hlsSegMatch = pathname.match(/^\/hls\/seg\.(ts|m4s|mp4|key)$/);
          if (hlsSegMatch) return await serveHlsSegment(req, res, url, hlsSegMatch[1]);
          if (pathname === "/api/vpn/action") {
            const action = url.searchParams.get("action") || "connect";
            if (!["connect", "restart", "disconnect", "rotate", "status"].includes(action)) return sendJson(res, 400, { ok: false, error: "invalid action" });
            if (action === "status") return sendJson(res, 200, { ok: true, status: await combinedStatus() });
            await requestVpnAction(action);
            const status = await combinedStatus();
            const ok = action === "disconnect" ? status.vpn && status.vpn.connected === false : !!(status.vpn && status.vpn.connected);
            const messages = { connect: "NordLynx verbunden", restart: "NordLynx neu verbunden", rotate: "Server gewechselt", disconnect: "NordLynx getrennt" };
            return sendJson(res, 200, { ok, message: ok ? messages[action] : "Status pr\xFCfen", error: ok ? null : status.vpn?.error || "Verbindung nicht best\xE4tigt", status });
          }
          const vpnUiMatch = pathname.match(/^\/vpn\/(connect|restart|disconnect|rotate)$/);
          if (vpnUiMatch) {
            const action = vpnUiMatch[1];
            await requestVpnAction(action);
            if (url.searchParams.get("ui") === "1" || String(req.headers.accept || "").includes("text/html")) return redirect(res, "/configure");
            const status = await combinedStatus();
            return sendJson(res, 200, { ok: true, action, status });
          }
          const streamMatch = pathname.match(/^\/stream\/(movie|series)\/(.+)\.json$/);
          if (streamMatch) {
            const [, type, id] = streamMatch;
            if (!/^tt\d+/.test(id)) return sendJson(res, 200, { streams: [] });
            const vpn = IOS_EMBEDDED ? null : await ensureVpnReady();
            const sourceParam = url.searchParams.get("sources");
            const sourceFilter = sourceParam ? new Set(sourceParam.split(",").map((s) => s.trim()).filter(Boolean)) : null;
            const result = await getStreams(type, id, sourceFilter);
            const vpnReady = !!(vpn && vpn.connected);
            const modeLabel = result.diagnostics.usedFallback ? result.diagnostics.directDynamic ? "DE-WEB-DIRECT" : result.diagnostics.fallbackMerged ? "DE-RD+WEB" : "DE-WEB-FALLBACK" : "DE-RD";
            const baseLine = `[${(/* @__PURE__ */ new Date()).toISOString()}] ${type}/${id}: ${result.streams.length} ${modeLabel} streams in ${result.diagnostics.totalMs}ms${IOS_EMBEDDED ? "" : ` vpn=${vpnReady ? "ON" : "OFF"}`} ${result.cached ? "(cache)" : JSON.stringify({ upstreams: Object.fromEntries(Object.entries(result.diagnostics.upstreams).map(([k, v]) => [k, `${v.raw}->${v.kept}${v.error ? " ERR:" + v.error : ""}`])), validation: result.diagnostics.validation, fallback: result.diagnostics.usedFallback, merged: result.diagnostics.fallbackMerged || void 0, direct: result.diagnostics.directDynamic || void 0 })}`;
            writeAddonLog(baseLine.replace(/^\[[^\]]+\]\s*/, ""));
            console.log(baseLine);
            return sendJson(res, 200, { streams: result.streams }, IOS_EMBEDDED ? {} : { "X-NordLynx-Connected": String(vpnReady) });
          }
          const metaMatch = pathname.match(/^\/meta\/(movie|series|other)\/(.+)\.json$/);
          if (metaMatch) {
            const [, type, id] = metaMatch;
            if (type === "other" && id === "vpn-status") return sendJson(res, 200, { meta: vpnMeta() });
            return sendJson(res, 404, { meta: null });
          }
          const catalogMatch = pathname.match(/^\/catalog\/(movie|series|other)\/([^/]+?)(?:\/(.+?))?\.json$/);
          if (catalogMatch) {
            const [, type, id, extra] = catalogMatch;
            const extraQuery = new URLSearchParams(extra || "");
            for (const [k, v] of url.searchParams.entries()) if (!extraQuery.has(k)) extraQuery.set(k, v);
            return serveCatalog(res, type, id, extraQuery);
          }
          return sendJson(res, 404, { error: "not found" });
        } catch (error) {
          writeAddonLog(`Request error ${req.method} ${req.url}: ${error?.stack || error}`);
          console.error("Request error:", error);
          return sendJson(res, 500, { error: "internal error", message: error?.message || String(error) });
        }
      }
      server.listen(PORT, HOST, () => {
        console.log(`[${(/* @__PURE__ */ new Date()).toISOString()}] Deutsch Ultra 4K addon v${VERSION} listening on http://${HOST}:${PORT}`);
        console.log(`Upstreams: ${config.upstreams.filter((u) => u.enabled !== false).map((u) => u.id).join(", ")}`);
      });
      process.on("SIGTERM", () => server.close(() => process.exit(0)));
      process.on("SIGINT", () => server.close(() => process.exit(0)));
    }
  });

  // addon/ios-entry.js
  process.env.DEUTSCH_ULTRA_IOS = "1";
  process.env.PORT = process.env.DEUTSCH_ULTRA_PORT || "7811";
  process.env.DEUTSCH_ULTRA_CONFIG = process.env.DEUTSCH_ULTRA_CONFIG || __require("node:path").join(__dirname, "config.json");
  var _iosDebugFs = __require("node:fs");
  var _iosDebugPath = __require("node:path").join(process.env.TMPDIR || process.env.HOME || __dirname, "stremio-debug.log");
  function _iosLog(msg) {
    try {
      _iosDebugFs.appendFileSync(_iosDebugPath, `[${(/* @__PURE__ */ new Date()).toISOString()}] ${msg}
`, "utf8");
    } catch {
    }
  }
  _iosLog(`ios-entry start tmp=${process.env.TMPDIR || ""} home=${process.env.HOME || ""} dirname=${__dirname} node=${process.version}`);
  process.on("uncaughtException", (err) => _iosLog(`uncaughtException: ${err && err.stack || err}`));
  process.on("unhandledRejection", (err) => _iosLog(`unhandledRejection: ${err && err.stack || err}`));
  var _origConsoleLog = console.log.bind(console);
  var _origConsoleError = console.error.bind(console);
  console.log = (...args) => {
    try {
      _iosLog(args.map((a) => typeof a === "string" ? a : JSON.stringify(a)).join(" "));
    } catch {
    }
    try {
      _origConsoleLog(...args);
    } catch {
    }
  };
  console.error = (...args) => {
    try {
      _iosLog("ERR " + args.map((a) => a && a.stack || String(a)).join(" "));
    } catch {
    }
    try {
      _origConsoleError(...args);
    } catch {
    }
  };
  try {
    const iosFetch = require_ios_fetch();
    globalThis.fetch = iosFetch.fetch;
    _iosLog("ios-fetch installed");
  } catch (err) {
    _iosLog(`ios-fetch install failed: ${err && err.stack || err}`);
  }
  try {
    require_server();
    _iosLog("server.js required");
  } catch (err) {
    _iosLog(`server.js load failed: ${err && err.stack || err}`);
  }
})();
