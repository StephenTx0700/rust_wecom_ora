/**
 * wecom-orca-bridge Orca 插件后台 Worker（路线 C：Thin Plugin + Managed Sidecar）
 *
 * 职责：
 * 1. 自动发现运行中的 `wecom-orca-bridge`（读取 `admin.json`，仅允许回环地址）；
 * 2. 管理本地 Sidecar 生命周期（探测二进制、detached 后台拉起、优雅停止/重启、版本对齐）；
 * 3. 支持用户显式触发的官方 GitHub Release 下载安装（强制 HTTPS 白名单 + SHA256SUMS.txt 校验）；
 * 4. 代理管理 API、一键 Doctor 自检、轻量指标快照与脱敏诊断包导出。
 *
 * 安全原则：
 * - 绝不向前端 HTML 面板返回 `token` 或密钥；
 * - 仅访问本机回环管理 API（禁止携带 userinfo、禁止重定向）；
 * - 所有子进程调用均为参数数组（无 shell 拼接）；
 * - 若 Orca 运行时沙盒限制子进程，优雅降级为手动启动指引。
 */
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFile, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const BRIDGE_HOME = path.join(os.homedir(), ".wecom-orca-bridge");
const MANAGED_BIN_DIR = path.join(BRIDGE_HOME, "bin");
const MANAGED_LOG_DIR = path.join(BRIDGE_HOME, "logs");
const MANAGED_LOG_FILE = path.join(MANAGED_LOG_DIR, "bridge.log");
const SIDECAR_PID_FILE = path.join(BRIDGE_HOME, "sidecar.pid");
const RELEASE_REPO = "StephenTx0700/wecom_orca";
const MAX_ARCHIVE_BYTES = 150 * 1024 * 1024;
const ALLOWED_RELEASE_HOSTS = new Set([
  "github.com",
  "api.github.com",
  "objects.githubusercontent.com",
  "release-assets.githubusercontent.com",
]);

let activeStartPromise = null;

function binaryName() {
  return process.platform === "win32" ? "wecom-orca-bridge.exe" : "wecom-orca-bridge";
}

function resolvePlatformTarget() {
  const { platform, arch } = process;
  if (platform === "linux" && arch === "x64") return { target: "x86_64-unknown-linux-gnu", ext: ".tar.gz" };
  if (platform === "win32" && arch === "x64") return { target: "x86_64-pc-windows-msvc", ext: ".zip" };
  if (platform === "darwin" && arch === "x64") return { target: "x86_64-apple-darwin", ext: ".tar.gz" };
  if (platform === "darwin" && arch === "arm64") return { target: "aarch64-apple-darwin", ext: ".tar.gz" };
  return null;
}

function getAdminCandidates() {
  const candidates = [];
  if (process.env.WECOM_BRIDGE_ADMIN_FILE) {
    candidates.push(process.env.WECOM_BRIDGE_ADMIN_FILE);
  }
  candidates.push(path.join(BRIDGE_HOME, "admin.json"));
  candidates.push(path.resolve(here, "..", "data", "admin.json"));
  candidates.push(path.join(process.cwd(), "data", "admin.json"));
  return candidates;
}

function getBinaryCandidates() {
  const bin = binaryName();
  const candidates = [];
  if (process.env.WECOM_BRIDGE_BIN) {
    candidates.push(process.env.WECOM_BRIDGE_BIN);
  }
  candidates.push(path.join(MANAGED_BIN_DIR, bin));
  candidates.push(path.resolve(here, "..", bin));
  candidates.push(path.resolve(here, "..", "target", "release", bin));
  candidates.push(path.resolve(process.cwd(), bin));
  candidates.push(path.resolve(process.cwd(), "target", "release", bin));
  const envPath = process.env.PATH || "";
  for (const dir of envPath.split(path.delimiter)) {
    const trimmed = dir.trim();
    if (trimmed) {
      candidates.push(path.join(trimmed, bin));
    }
  }
  return candidates;
}

function getConfigCandidates() {
  const candidates = [];
  if (process.env.WECOM_BRIDGE_CONFIG) {
    candidates.push(process.env.WECOM_BRIDGE_CONFIG);
  }
  candidates.push(path.join(BRIDGE_HOME, "config.toml"));
  candidates.push(path.resolve(here, "..", "config.toml"));
  candidates.push(path.join(process.cwd(), "config.toml"));
  return candidates;
}

function isExecutableFile(filePath) {
  try {
    const stat = fs.statSync(filePath);
    if (!stat.isFile()) return false;
    if (process.platform !== "win32") {
      fs.accessSync(filePath, fs.constants.X_OK);
    }
    return true;
  } catch (_) {
    return false;
  }
}

function findBridgeBinary() {
  for (const candidate of getBinaryCandidates()) {
    if (candidate && isExecutableFile(candidate)) {
      return candidate;
    }
  }
  return null;
}

function findBridgeConfig() {
  for (const candidate of getConfigCandidates()) {
    try {
      if (candidate && fs.statSync(candidate).isFile()) {
        return candidate;
      }
    } catch (_) {
      // continue
    }
  }
  return null;
}

function assertLoopbackUrl(rawUrl) {
  const parsed = new URL(rawUrl);
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("仅允许 HTTP(S) 回环管理地址");
  }
  if (parsed.username || parsed.password) {
    throw new Error("拒绝包含凭证字段的管理地址");
  }
  const host = parsed.hostname.toLowerCase();
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "::1" && host !== "[::1]") {
    throw new Error(`拒绝访问非本机回环地址: ${parsed.hostname}`);
  }
  return rawUrl.replace(/\/+$/, "");
}

function assertAllowedReleaseUrl(rawUrl) {
  const parsed = new URL(rawUrl);
  if (parsed.protocol !== "https:") {
    throw new Error("下载更新仅允许 HTTPS 协议");
  }
  if (parsed.username || parsed.password) {
    throw new Error("拒绝包含凭证字段的下载地址");
  }
  const host = parsed.hostname.toLowerCase();
  if (!ALLOWED_RELEASE_HOSTS.has(host)) {
    throw new Error(`拒绝访问非官方发布域名: ${parsed.hostname}`);
  }
  if (host === "github.com" && !parsed.pathname.startsWith(`/${RELEASE_REPO}/releases/`)) {
    throw new Error(`拒绝访问非本仓库发布路径: ${parsed.pathname}`);
  }
  if (host === "api.github.com" && !parsed.pathname.startsWith(`/repos/${RELEASE_REPO}/releases`)) {
    throw new Error(`拒绝访问非本仓库 API 路径: ${parsed.pathname}`);
  }
  return parsed.toString();
}

async function fetchReleaseResource(rawUrl, timeoutMs = 30000, maxBytes = MAX_ARCHIVE_BYTES) {
  let currentUrl = assertAllowedReleaseUrl(rawUrl);
  for (let hop = 0; hop < 6; hop += 1) {
    const res = await fetch(currentUrl, {
      method: "GET",
      redirect: "manual",
      signal: AbortSignal.timeout(timeoutMs),
      headers: {
        "User-Agent": "wecom-orca-bridge-plugin",
        Accept: "application/vnd.github+json, application/octet-stream, text/plain;q=0.9",
      },
    });
    if (res.status >= 300 && res.status < 400) {
      const location = res.headers.get("location");
      if (!location) {
        throw new Error(`下载重定向缺少 Location（HTTP ${res.status}）`);
      }
      currentUrl = assertAllowedReleaseUrl(new URL(location, currentUrl).toString());
      continue;
    }
    if (!res.ok) {
      throw new Error(`下载失败（HTTP ${res.status}）`);
    }
    const contentLen = Number(res.headers.get("content-length") || "0");
    if (contentLen > maxBytes) {
      throw new Error(`下载文件过大（${contentLen} bytes，超过限制 ${maxBytes} bytes）`);
    }
    const chunks = [];
    let total = 0;
    if (res.body && typeof res.body.getReader === "function") {
      const reader = res.body.getReader();
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        total += value.byteLength;
        if (total > maxBytes) {
          throw new Error(`下载内容超过大小限制（${maxBytes} bytes）`);
        }
        chunks.push(Buffer.from(value));
      }
      return Buffer.concat(chunks, total);
    }
    const buf = Buffer.from(await res.arrayBuffer());
    if (buf.byteLength > maxBytes) {
      throw new Error(`下载内容超过大小限制（${maxBytes} bytes）`);
    }
    return buf;
  }
  throw new Error("下载重定向次数过多");
}

function parseSha256Sums(text, assetName) {
  for (const line of String(text || "").split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const match = trimmed.match(/^([0-9a-fA-F]{64})\s+\*?(.+)$/);
    if (!match) continue;
    const hash = match[1].toLowerCase();
    const file = path.basename(match[2].trim());
    if (file === assetName) {
      return hash;
    }
  }
  return null;
}

function sha256Matches(buffer, expectedHex) {
  const actual = crypto.createHash("sha256").update(buffer).digest();
  const expected = Buffer.from(expectedHex, "hex");
  return actual.length === expected.length && crypto.timingSafeEqual(actual, expected);
}

function runExecFile(program, args, options = {}) {
  return new Promise((resolve, reject) => {
    execFile(program, args, { timeout: 60000, windowsHide: true, ...options }, (err, stdout, stderr) => {
      if (err) {
        reject(new Error(String(stderr || err.message || err).trim().slice(0, 240)));
      } else {
        resolve(String(stdout || ""));
      }
    });
  });
}

function findFileRecursive(dir, targetName) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isSymbolicLink()) continue;
    if (entry.isDirectory()) {
      const found = findFileRecursive(full, targetName);
      if (found) return found;
    } else if (entry.isFile() && entry.name === targetName) {
      return full;
    }
  }
  return null;
}

function readManagedPid() {
  try {
    const raw = fs.readFileSync(SIDECAR_PID_FILE, "utf8").trim();
    const pid = Number(raw);
    return Number.isInteger(pid) && pid > 0 ? pid : null;
  } catch (_) {
    return null;
  }
}

function writeManagedPid(pid) {
  try {
    fs.mkdirSync(BRIDGE_HOME, { recursive: true, mode: 0o700 });
    fs.writeFileSync(SIDECAR_PID_FILE, `${pid}\n`, { mode: 0o600 });
  } catch (_) {
    // non-fatal
  }
}

function removeManagedPid() {
  try {
    fs.unlinkSync(SIDECAR_PID_FILE);
  } catch (_) {
    // ignore
  }
}

function isPidAlive(pid) {
  if (!pid || !Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err && err.code === "EPERM";
  }
}

function loadAdminInfo() {
  if (process.env.WECOM_BRIDGE_ADMIN_URL && process.env.WECOM_BRIDGE_ADMIN_TOKEN) {
    return {
      url: assertLoopbackUrl(process.env.WECOM_BRIDGE_ADMIN_URL),
      token: process.env.WECOM_BRIDGE_ADMIN_TOKEN,
      source: "env",
      pid: null,
      version: null,
      git_sha: null,
      config_path: null,
    };
  }
  for (const file of getAdminCandidates()) {
    try {
      if (fs.existsSync(file)) {
        const data = JSON.parse(fs.readFileSync(file, "utf8"));
        if (data && data.url && data.token) {
          return {
            url: assertLoopbackUrl(String(data.url)),
            token: String(data.token),
            source: file,
            pid: Number.isInteger(data.pid) ? data.pid : null,
            version: data.version ? String(data.version) : null,
            git_sha: data.git_sha ? String(data.git_sha) : null,
            config_path: data.config_path ? String(data.config_path) : null,
          };
        }
      }
    } catch (_) {
      // 继续尝试下一个候选路径
    }
  }
  return null;
}

function redactLocalText(raw) {
  let text = String(raw || "");
  const home = os.homedir();
  if (home && home.length > 1) {
    text = text.split(home).join("~");
  }
  return text;
}

function redactObject(value) {
  if (typeof value === "string") {
    return redactLocalText(value);
  }
  if (Array.isArray(value)) {
    return value.map(redactObject);
  }
  if (value && typeof value === "object") {
    const out = {};
    for (const [k, v] of Object.entries(value)) {
      const lower = k.toLowerCase();
      if (
        lower === "token" ||
        lower === "secret" ||
        lower === "password" ||
        lower === "authorization" ||
        lower === "x-admin-token" ||
        lower.endsWith("_secret") ||
        lower.endsWith("_token")
      ) {
        out[k] = "<redacted>";
      } else {
        out[k] = redactObject(v);
      }
    }
    return out;
  }
  return value;
}

async function callAdmin(method, apiPath, body, timeoutMs = 20000, pinnedInfo = null) {
  const info = pinnedInfo || loadAdminInfo();
  if (!info) {
    return {
      ok: false,
      offline: true,
      error: "未找到运行中的 wecom-orca-bridge（可直接点击「启动桥接」，或设置 WECOM_BRIDGE_ADMIN_FILE）。",
    };
  }
  const headers = {
    "X-Admin-Token": info.token,
    "Content-Type": "application/json",
  };
  try {
    const res = await fetch(`${info.url}${apiPath}`, {
      method,
      headers,
      redirect: "error",
      signal: AbortSignal.timeout(timeoutMs),
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      return {
        ok: false,
        status: res.status,
        error: data.error || `管理接口返回 HTTP ${res.status}`,
      };
    }
    return data;
  } catch (err) {
    if (err && (err.name === "TimeoutError" || err.name === "AbortError")) {
      return {
        ok: false,
        timeout: true,
        error: `请求本机管理 API 超时（${Math.round(timeoutMs / 1000)} 秒），后台热加载可能仍在执行，请稍后刷新查看状态。`,
      };
    }
    return {
      ok: false,
      offline: true,
      error: `无法连接本机管理 API：${err && err.message ? err.message : String(err)}`,
    };
  }
}

async function probeSidecarOnline() {
  const info = loadAdminInfo();
  if (!info) return null;
  const st = await callAdmin("GET", "/api/status", undefined, 4000, info);
  if (st && st.ok) {
    return { info, status: st };
  }
  return null;
}

async function getSidecarStatus() {
  const binaryPath = findBridgeBinary();
  const configPath = findBridgeConfig();
  const platformInfo = resolvePlatformTarget();
  const managedPid = readManagedPid();
  const managedAlive = isPidAlive(managedPid);
  const online = await probeSidecarOnline();

  if (online) {
    const pid = online.info.pid || (managedAlive ? managedPid : null);
    const managed = Boolean(managedAlive && pid && pid === managedPid);
    return {
      ok: true,
      running: true,
      mode: managed ? "managed" : "attached",
      url: online.info.url,
      pid,
      version: online.status.version || online.info.version || "",
      git_sha: online.status.git_sha || online.info.git_sha || "",
      binary_found: Boolean(binaryPath),
      binary_path: binaryPath ? redactLocalText(binaryPath) : null,
      config_found: Boolean(configPath || online.info.config_path),
      config_path: online.info.config_path
        ? redactLocalText(online.info.config_path)
        : (configPath ? redactLocalText(configPath) : null),
      log_file: redactLocalText(MANAGED_LOG_FILE),
      platform_target: platformInfo ? platformInfo.target : `${process.platform}-${process.arch}`,
      can_install: Boolean(platformInfo),
    };
  }

  return {
    ok: true,
    running: false,
    mode: binaryPath ? (configPath ? "stopped" : "needs_config") : "missing_binary",
    url: null,
    pid: managedAlive ? managedPid : null,
    version: null,
    git_sha: null,
    binary_found: Boolean(binaryPath),
    binary_path: binaryPath ? redactLocalText(binaryPath) : null,
    config_found: Boolean(configPath),
    config_path: configPath ? redactLocalText(configPath) : null,
    log_file: redactLocalText(MANAGED_LOG_FILE),
    platform_target: platformInfo ? platformInfo.target : `${process.platform}-${process.arch}`,
    can_install: Boolean(platformInfo),
  };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function startSidecarInternal() {
  const existing = await probeSidecarOnline();
  if (existing) {
    return {
      ok: true,
      already_running: true,
      message: "桥接服务已在运行，已自动附着。",
      sidecar: await getSidecarStatus(),
    };
  }

  const binPath = findBridgeBinary();
  if (!binPath) {
    return {
      ok: false,
      missing_binary: true,
      error: "未找到 wecom-orca-bridge 可执行文件，请先点击「下载并安装」或将二进制放到 ~/.wecom-orca-bridge/bin/。",
    };
  }

  const cfgPath = findBridgeConfig();
  if (!cfgPath) {
    return {
      ok: false,
      needs_config: true,
      error: "未检测到 config.toml，请先运行一次 `wecom-orca-bridge setup` 或将配置文件放到 ~/.wecom-orca-bridge/config.toml。",
    };
  }

  const oldPid = readManagedPid();
  const discovered = loadAdminInfo();
  if (isPidAlive(oldPid) || isPidAlive(discovered && discovered.pid)) {
    for (let i = 0; i < 10; i += 1) {
      await sleep(500);
      if (await probeSidecarOnline()) {
        return { ok: true, already_running: true, message: "桥接服务已连接。", sidecar: await getSidecarStatus() };
      }
    }
    return { ok: false, timeout: true, error: "发现尚未确认退出的桥接进程；为避免双实例，不启动新进程。请检查管理接口或日志。" };
  }

  try {
    fs.mkdirSync(MANAGED_LOG_DIR, { recursive: true, mode: 0o700 });
  } catch (err) {
    return {
      ok: false,
      error: `无法创建日志目录：${err && err.message ? err.message : String(err)}`,
    };
  }

  let child;
  try {
    child = await new Promise((resolve, reject) => {
      const proc = spawn(binPath, ["--config", cfgPath, "--log-file", MANAGED_LOG_FILE], {
        cwd: path.dirname(cfgPath),
        detached: true,
        stdio: "ignore",
        windowsHide: true,
      });
      proc.once("error", reject);
      proc.once("spawn", () => resolve(proc));
    });
  } catch (err) {
    const code = err && err.code;
    const sandboxBlocked = code === "EACCES" || code === "EPERM";
    return {
      ok: false,
      sandbox_blocked: sandboxBlocked,
      error: sandboxBlocked
        ? `当前 Orca 插件运行时禁止拉起子进程（${code}），请在终端手动运行：${redactLocalText(binPath)} --config ${redactLocalText(cfgPath)}`
        : `启动桥接失败：${err && err.message ? err.message : String(err)}`,
    };
  }

  if (child.pid) {
    writeManagedPid(child.pid);
  }
  child.unref();

  for (let i = 0; i < 24; i += 1) {
    await sleep(500);
    const ready = await probeSidecarOnline();
    if (ready) {
      const metrics = await callAdmin("GET", "/api/metrics", undefined, 4000, ready.info);
      if (metrics && metrics.ok && child.pid === metrics.pid && (!ready.info.pid || ready.info.pid === child.pid)) {
        return { ok: true, pid: child.pid, message: "桥接服务已在后台启动并连接成功。", sidecar: await getSidecarStatus() };
      }
    }
    if (child.pid && !isPidAlive(child.pid)) {
      removeManagedPid();
      return {
        ok: false,
        error: `桥接进程启动后提前退出，请检查日志：${redactLocalText(MANAGED_LOG_FILE)}`,
      };
    }
  }

  return {
    ok: false,
    timeout: true,
    error: `已拉起桥接进程，但 12 秒内未检测到管理 API，请检查日志：${redactLocalText(MANAGED_LOG_FILE)}`,
  };
}

function startSidecar() {
  if (!activeStartPromise) {
    activeStartPromise = startSidecarInternal().finally(() => {
      activeStartPromise = null;
    });
  }
  return activeStartPromise;
}

async function stopSidecar(requireIdle = false, expectedPid = null) {
  const online = await probeSidecarOnline();
  if (!online) {
    if (expectedPid && isPidAlive(expectedPid)) return { ok: false, error: "原托管进程仍存在且管理接口不可用，未停止。" };
    const orphanPid = readManagedPid();
    const info = loadAdminInfo();
    if (isPidAlive(orphanPid) || isPidAlive(info && info.pid)) {
      // Bare PID files may be stale or reused. Never kill an unverified process,
      // and do not interpret management connectivity loss as a successful stop.
      return { ok: false, error: "发现未响应管理接口的进程，无法核对身份或确认退出；未发送终止信号。请检查桥接日志。" };
    }
    removeManagedPid();
    return { ok: true, already_stopped: true, message: "未发现运行中的桥接进程。", sidecar: await getSidecarStatus() };
  }
  const metrics = await callAdmin("GET", "/api/metrics", undefined, 5000, online.info);
  const pid = metrics && metrics.pid;
  if (!metrics || !metrics.ok || !Number.isInteger(pid) || pid <= 0 ||
      (online.info.pid && online.info.pid !== pid) || (expectedPid && expectedPid !== pid) || !isPidAlive(pid)) {
    return { ok: false, error: "管理接口未确认原进程 PID；未停止任何进程。" };
  }
  if (requireIdle && metrics.in_flight_turns !== 0) {
    return { ok: false, error: "仍有执行中的任务或空闲状态不明；请等待任务完成后再升级。" };
  }
  const res = await callAdmin("POST", "/api/shutdown", {}, 10000, online.info);
  if (!res || !res.ok) {
    return { ok: false, error: (res && res.error) || "请求优雅停止失败。" };
  }
  for (let i = 0; i < 180; i += 1) {
    await sleep(500);
    if (!isPidAlive(pid)) {
      if (readManagedPid() === pid) removeManagedPid();
      return { ok: true, message: "已确认原桥接进程退出。", sidecar: await getSidecarStatus() };
    }
  }
  return { ok: false, timeout: true, error: "已请求优雅关闭，90 秒内原进程仍存在；未强制停止，请稍后检查。" };
}

async function restartSidecar() {
  const stopped = await stopSidecar();
  if (!stopped.ok) return stopped;
  return startSidecar();
}

function pluginReleaseTag() {
  const manifest = JSON.parse(fs.readFileSync(path.join(here, "orca-plugin.json"), "utf8"));
  const version = manifest.version;
  if (typeof version !== "string" || !/^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/.test(version)) {
    throw new Error("插件版本不是稳定发行版本，不能自动安装 Bridge");
  }
  return "v" + version;
}

function matchingNativeVersion(info, tag) {
  return info && info.name === "wecom-orca-bridge" && info.version === tag.slice(1) &&
    typeof info.git_sha === "string" && /^[a-f0-9]{7,40}$/i.test(info.git_sha);
}

async function installSidecarBinary() {
  const plat = resolvePlatformTarget();
  if (!plat) {
    return {
      ok: false,
      error: `暂不支持当前平台自动下载（${process.platform}-${process.arch}），请从 GitHub Releases 手动下载。`,
    };
  }
  const assetName = `wecom-orca-bridge-${plat.target}${plat.ext}`;
  let release, expectedTag;
  try {
    expectedTag = pluginReleaseTag();
    const metaBuf = await fetchReleaseResource(
      `https://api.github.com/repos/${RELEASE_REPO}/releases/tags/${expectedTag}`,
      15000,
      2 * 1024 * 1024,
    );
    release = JSON.parse(metaBuf.toString("utf8"));
    if (release.tag_name !== expectedTag || release.draft !== false || release.prerelease !== false) {
      throw new Error("GitHub Release 与当前插件版本不一致或不是正式发行");
    }
  } catch (err) {
    return {
      ok: false,
      error: `查询当前插件对应的正式版本失败：${err && err.message ? err.message : String(err)}`,
    };
  }

  const assets = Array.isArray(release && release.assets) ? release.assets : [];
  const pkgAsset = assets.find((a) => a && a.name === assetName && a.browser_download_url);
  const sumAsset = assets.find((a) => a && a.name === "SHA256SUMS.txt" && a.browser_download_url);
  if (!pkgAsset) {
    return {
      ok: false,
      error: `最新 Release 未找到适配当前平台的包：${assetName}`,
    };
  }
  if (!sumAsset) {
    return {
      ok: false,
      error: "最新 Release 缺少 SHA256SUMS.txt 校验文件，出于安全原因拒绝自动安装（请手动下载校验）。",
    };
  }

  let expectedHash;
  let archiveBuf;
  try {
    const sumBuf = await fetchReleaseResource(sumAsset.browser_download_url, 15000, 1024 * 1024);
    expectedHash = parseSha256Sums(sumBuf.toString("utf8"), assetName);
    if (!expectedHash) {
      return {
        ok: false,
        error: `SHA256SUMS.txt 中未找到 ${assetName} 的校验值，已中止安装。`,
      };
    }
    archiveBuf = await fetchReleaseResource(pkgAsset.browser_download_url, 120000, MAX_ARCHIVE_BYTES);
  } catch (err) {
    return {
      ok: false,
      error: `下载安装包失败：${err && err.message ? err.message : String(err)}`,
    };
  }

  if (!sha256Matches(archiveBuf, expectedHash)) {
    return {
      ok: false,
      error: "安装包 SHA256 校验不匹配，已拒绝安装。",
    };
  }

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "wecom-sidecar-"));
  try {
    const archivePath = path.join(tmpDir, assetName);
    const extractDir = path.join(tmpDir, "extract");
    fs.mkdirSync(extractDir, { recursive: true });
    fs.writeFileSync(archivePath, archiveBuf, { mode: 0o600 });

    if (plat.ext === ".tar.gz") {
      await runExecFile("tar", ["-xzf", archivePath, "-C", extractDir]);
    } else {
      await runExecFile(
        "powershell.exe",
        [
          "-NoProfile",
          "-NonInteractive",
          "-Command",
          "Expand-Archive -LiteralPath $env:WECOM_SRC -DestinationPath $env:WECOM_DST -Force",
        ],
        {
          env: {
            ...process.env,
            WECOM_SRC: archivePath,
            WECOM_DST: extractDir,
          },
        },
      );
    }

    const binName = binaryName();
    const extractedBin = findFileRecursive(extractDir, binName);
    if (!extractedBin) {
      return { ok: false, error: `解压后未找到可执行文件：${binName}` };
    }
    const stat = fs.lstatSync(extractedBin);
    if (!stat.isFile() || stat.isSymbolicLink()) {
      return { ok: false, error: "解压产物不是普通文件，已拒绝安装。" };
    }

    if (process.platform !== "win32") fs.chmodSync(extractedBin, 0o755);
    const versionInfo = JSON.parse(await runExecFile(extractedBin, ["--version", "--json"], { cwd: extractDir, timeout: 15000 }));
    if (!matchingNativeVersion(versionInfo, expectedTag)) {
      return { ok: false, error: "Bridge 可执行文件与当前插件发行版本不匹配，已拒绝安装。" };
    }

    fs.mkdirSync(MANAGED_BIN_DIR, { recursive: true, mode: 0o700 });
    const dest = path.join(MANAGED_BIN_DIR, binName);
    const staging = path.join(MANAGED_BIN_DIR, `.${binName}.${process.pid}.${Date.now()}.tmp`);
    fs.copyFileSync(extractedBin, staging);
    if (process.platform !== "win32") {
      fs.chmodSync(staging, 0o755);
    }

    let restartAfterInstall = false;
    const managedPid = readManagedPid();
    const online = await probeSidecarOnline();
    const discovered = loadAdminInfo();
    if (online || isPidAlive(managedPid) || isPidAlive(discovered && discovered.pid)) {
      // Only replace a managed, authenticated process. Do not stop an
      // independently launched bridge just because it shares a discovery file.
      const metrics = online && await callAdmin("GET", "/api/metrics", undefined, 5000, online.info);
      if (!metrics || !metrics.ok || metrics.pid !== managedPid || !isPidAlive(managedPid)) {
        try { fs.rmSync(staging, { force: true }); } catch (_) {}
        return { ok: false, error: "发现运行中的或身份不明的桥接进程；未替换二进制。请先核对并停止。" };
      }
      const stopped = await stopSidecar(true,managedPid);
      if (!stopped.ok) {
        try { fs.rmSync(staging, { force: true }); } catch (_) {}
        return { ok: false, error: "升级前停止托管进程失败：" + (stopped.error || "未知错误") };
      }
      restartAfterInstall = true;
    }
    try {
      if (fs.existsSync(dest)) {
        const backupStage = staging + ".previous";
        fs.copyFileSync(dest, backupStage);
        fs.renameSync(backupStage, dest + ".previous");
      }
      fs.renameSync(staging, dest);
    } catch (err) {
      try { fs.rmSync(staging, { force: true }); } catch (_) {}
      try { fs.rmSync(staging + ".previous", { force: true }); } catch (_) {}
      return { ok: false, error: "二进制替换失败，未启动新程序：" + (err.code || err.message) };
    }

    let message = `已校验 SHA256 并安装 ${release.tag_name || expectedTag} 至托管目录。`;
    if (restartAfterInstall) {
      const restarted = await startSidecar();
      if (restarted && restarted.ok) {
        message += " 已自动重启托管桥接服务。";
      } else {
        return { ok: false, installed: true, error: "已安装但新程序未通过启动检查，上一版二进制保留在 .previous；未恢复配置或数据库。 " + ((restarted && restarted.error) || "") };
      }
    }

    return {
      ok: true,
      version: release.tag_name || "",
      sha256: expectedHash,
      binary_path: redactLocalText(dest),
      message,
      sidecar: await getSidecarStatus(),
    };
  } catch (err) {
    return {
      ok: false,
      error: `安装失败：${err && err.message ? err.message : String(err)}`,
    };
  } finally {
    try {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    } catch (_) {
      // ignore
    }
  }
}

async function runOfflineDoctor() {
  const sc = await getSidecarStatus();
  const checks = [
    {
      id: "sidecar_process",
      label: "桥接服务进程",
      status: "error",
      detail: "当前未检测到运行中的 wecom-orca-bridge",
      hint: sc.binary_found
        ? (sc.config_found ? "点击「启动桥接」自动拉起" : "先运行 wecom-orca-bridge setup 生成 config.toml")
        : "点击「下载并安装」获取对应平台二进制",
    },
    {
      id: "binary",
      label: "可执行文件",
      status: sc.binary_found ? "ok" : "error",
      detail: sc.binary_found ? `已找到（${sc.binary_path}）` : "未找到 wecom-orca-bridge 二进制",
      hint: sc.binary_found ? undefined : "支持一键从 GitHub Releases 下载并校验 SHA256",
    },
    {
      id: "config",
      label: "配置文件",
      status: sc.config_found ? "ok" : "warn",
      detail: sc.config_found ? `已找到（${sc.config_path}）` : "未找到 config.toml",
      hint: sc.config_found ? undefined : "请先运行 wecom-orca-bridge setup 或放置 config.toml",
    },
  ];
  return {
    ok: true,
    offline: true,
    overall: "error",
    checks,
  };
}

async function handleDoctor() {
  const online = await probeSidecarOnline();
  if (!online) {
    return runOfflineDoctor();
  }
  const res = await callAdmin("GET", "/api/doctor", undefined, 25000);
  if (res && res.ok) {
    return res;
  }
  if (res && res.status === 404) {
    return {
      ok: false,
      error: "当前运行的桥接版本较旧，尚未支持 /api/doctor，请升级桥接二进制。",
    };
  }
  return res;
}

async function exportDiagnostics() {
  const sidecar = await getSidecarStatus();
  const doctor = await handleDoctor();
  const metrics = sidecar.running
    ? await callAdmin("GET", "/api/metrics", undefined, 8000)
    : { ok: false, offline: true };
  const report = redactObject({
    generated_at: new Date().toISOString(),
    plugin_runtime: {
      platform: process.platform,
      arch: process.arch,
      node: process.version,
    },
    sidecar,
    doctor,
    metrics,
  });
  return { ok: true, report };
}

async function handleAction(action, payload) {
  switch (action) {
    case "sidecarStatus":
      return getSidecarStatus();
    case "sidecarStart":
      return startSidecar();
    case "sidecarStop":
      return stopSidecar();
    case "sidecarRestart":
      return restartSidecar();
    case "sidecarInstall":
      return installSidecarBinary();
    case "doctor":
      return handleDoctor();
    case "metrics":
      return callAdmin("GET", "/api/metrics", undefined, 8000);
    case "exportDiagnostics":
      return exportDiagnostics();
    case "cancelWaiting":
      return callAdmin("POST", "/api/tasks/cancel-waiting", payload || {});
    case "tasks": {
      const q = new URLSearchParams(payload || {});
      return callAdmin("GET", "/api/tasks?" + q.toString());
    }
    case "status": {
      const acct = payload && payload.account ? `?account=${encodeURIComponent(String(payload.account))}` : "";
      return callAdmin("GET", `/api/status${acct}`);
    }
    case "targets":
      return callAdmin("GET", "/api/targets");
    case "saveSettings":
      return callAdmin("POST", "/api/settings", payload || {});
    case "directories":
      return callAdmin("POST", "/api/directories", payload || {}, 90000);
    case "filePolicy":
      return callAdmin("GET", "/api/file-policy");
    case "saveFilePolicy":
      return callAdmin("POST", "/api/file-policy", payload || {});
    case "addAccount": {
      const { id, bot_name, default_terminal } = payload || {};
      return callAdmin("POST", "/api/accounts", { id, bot_name, default_terminal }, 45000);
    }
    case "setAccountEnabled":
      return callAdmin("POST", "/api/accounts/enabled", payload || {}, 75000);
    case "setupOrchestration":
      return callAdmin("POST", "/api/orchestration/setup", payload || {});
    case "createBot":
      return callAdmin("POST", "/api/orchestration/create-bot", payload || {});
    case "pairStart":
      return callAdmin("POST", "/api/pair/start", payload || {});
    case "pairStatus": {
      const scode = encodeURIComponent(String((payload && payload.scode) || ""));
      const pairAcct = payload && payload.account_id ? "&account_id=" + encodeURIComponent(String(payload.account_id)) : "";
      const pairKey = payload && payload.pair_key ? "&pair_key=" + encodeURIComponent(String(payload.pair_key)) : "";
      return callAdmin("GET", `/api/pair/status?scode=${scode}` + pairAcct + pairKey);
    }
    case "pairApply":
      return callAdmin("POST", "/api/pair/apply", payload || {}, 45000);
    case "sessions":
      return callAdmin("GET", "/api/sessions");
    case "stats":
      return callAdmin("GET", "/api/stats");
    default:
      return { ok: false, error: `未知操作: ${action}` };
  }
}

const CONNECTION_STATUS_ID = "wecom-connection";
const CONNECTION_STATUS_INTERVAL_MS = 15000;
let stopConnectionStatus = null;

/** The admin metrics are the source of truth, not the mere presence of admin.json. */
function formatConnectionStatus(metrics) {
  const unknown = {
    text: "企微: 未知",
    tone: "neutral",
    tooltip: "桥接管理 API 不可用或连接指标缺失；当前在线状态未知。",
  };
  if (!metrics || metrics.ok !== true) return unknown;
  const { accounts_total: total, accounts_enabled: enabled,
    accounts_connected: connected, accounts_reconnecting: reconnecting,
    accounts_kicked: kicked } = metrics;
  if (![total, enabled, connected, reconnecting, kicked].every(
    count => Number.isSafeInteger(count) && count >= 0,
  ) || enabled > total || connected > enabled || reconnecting > enabled || kicked > enabled) {
    return unknown;
  }
  const summary = `在线 ${connected}/${enabled}，已配置 ${total}，重连 ${reconnecting}，被踢下线 ${kicked}。`;
  const tooltip = summary + "在线指 WS 已连接或回调模式已启用；详情请打开企业微信 Bridge 面板。";
  const label = `企微: ${connected}/${enabled}`;
  if (enabled === 0) return { text: "企微: 未启用", tone: "neutral", tooltip };
  if (kicked > 0) return { text: label + " 被踢", tone: "danger", tooltip };
  if (reconnecting > 0) return { text: label + " 重连中", tone: "warning", tooltip };
  if (connected === 0) return { text: label + " 离线", tone: "danger", tooltip };
  if (connected < enabled) return { text: label + " 部分离线", tone: "warning", tooltip };
  return { text: label + " 在线", tone: "success", tooltip };
}

function startConnectionStatus(orca) {
  const { host } = orca || {};
  if (!host || typeof host.has !== "function" || !host.has("statusBar.update")) return null;
  let stopped = false;
  let timer;
  async function refresh() {
    try {
      // A timeout below the refresh interval prevents long-lived overlapping requests.
      const metrics = await callAdmin("GET", "/api/metrics", undefined, 4000);
      if (!stopped) await host.call("statusBar.update", {
        id: CONNECTION_STATUS_ID,
        ...formatConnectionStatus(metrics),
      });
    } catch (_) {
      // Discovery (including an invalid env URL) or the host update may fail.
      // Never log credentials, raw response/error text or stale online counts.
      if (!stopped) {
        try {
          await host.call("statusBar.update", {
            id: CONNECTION_STATUS_ID,
            ...formatConnectionStatus(null),
          });
        } catch (_) {}
      }
    } finally {
      // Recursive timeout means a slow request cannot overlap the next check.
      if (!stopped) timer = setTimeout(refresh, CONNECTION_STATUS_INTERVAL_MS);
    }
  }
  void refresh();
  return () => {
    stopped = true;
    clearTimeout(timer);
  };
}

export default function activate(orca) {
  if (orca && orca.panels && typeof orca.panels.handle === "function") {
    orca.panels.handle("wecom:action", async (input) =>
      handleAction(input && input.action, input && input.payload),
    );
  }
  deactivate();
  stopConnectionStatus = startConnectionStatus(orca);
}

export function deactivate() {
  if (stopConnectionStatus) stopConnectionStatus();
  stopConnectionStatus = null;
}

export {
  assertAllowedReleaseUrl,
  assertLoopbackUrl,
  formatConnectionStatus,
  handleAction,
  loadAdminInfo,
  matchingNativeVersion,
  pluginReleaseTag,
  parseSha256Sums,
  redactObject,
  sha256Matches,
};
