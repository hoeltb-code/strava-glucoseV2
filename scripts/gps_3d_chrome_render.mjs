import { spawn } from 'node:child_process';
import { mkdir, mkdtemp, rm, writeFile, appendFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import {createTrackingWriter} from './gps_3d_tracking_export.mjs';
import {captureTrackingFrame} from './gps_3d_tracking_capture.mjs';

function argumentsMap(argv) {
  const result = {};
  for (let index = 0; index < argv.length; index += 2) result[argv[index].replace(/^--/, '')] = argv[index + 1];
  return result;
}

function emit(message) {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

class DevToolsConnection {
  constructor(url) {
    this.url = url;
    this.nextId = 1;
    this.pending = new Map();
  }

  async connect() {
    this.socket = new WebSocket(this.url);
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('Connexion CDP expirée.')), 15000);
      this.socket.addEventListener('open', () => { clearTimeout(timeout); resolve(); }, { once: true });
      this.socket.addEventListener('error', () => { clearTimeout(timeout); reject(new Error('Connexion CDP impossible.')); }, { once: true });
    });
    this.socket.addEventListener('message', event => {
      const message = JSON.parse(String(event.data));
      if (!message.id || !this.pending.has(message.id)) return;
      const entry = this.pending.get(message.id);
      this.pending.delete(message.id);
      clearTimeout(entry.timeout);
      if (message.error) entry.reject(new Error(`${entry.method}: ${message.error.message}`));
      else entry.resolve(message.result || {});
    });
    this.socket.addEventListener('close', () => {
      for (const entry of this.pending.values()) {
        clearTimeout(entry.timeout);
        entry.reject(new Error('Chrome a fermé la connexion CDP.'));
      }
      this.pending.clear();
    });
  }

  call(method, params = {}, sessionId = undefined, timeoutMs = 90000) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`${method}: délai de ${timeoutMs} ms dépassé.`));
      }, timeoutMs);
      this.pending.set(id, { resolve, reject, timeout, method });
      this.socket.send(JSON.stringify({ id, method, params, ...(sessionId ? { sessionId } : {}) }));
    });
  }
}

async function waitForDevTools(chrome, timeoutMs = 30000) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('Chrome n’a pas publié son URL DevTools.')), timeoutMs);
    const lines = createInterface({ input: chrome.stderr });
    lines.on('line', line => {
      const match = line.match(/DevTools listening on (ws:\/\/\S+)/);
      if (match) {
        clearTimeout(timeout);
        resolve(match[1]);
      }
    });
    chrome.once('exit', code => {
      clearTimeout(timeout);
      reject(new Error(`Chrome s’est arrêté avant le rendu (code ${code}).`));
    });
  });
}

async function runtimeValue(cdp, sessionId, expression, timeoutMs = 90000) {
  const response = await cdp.call('Runtime.evaluate', {
    expression,
    awaitPromise: true,
    returnByValue: true,
    userGesture: true,
  }, sessionId, timeoutMs);
  if (response.exceptionDetails) {
    const detail = response.exceptionDetails.exception?.description || response.exceptionDetails.text || 'Erreur JavaScript dans Chrome.';
    throw new Error(detail);
  }
  return response.result?.value;
}

async function waitForRenderPage(cdp, sessionId, timeoutMs = 120000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    let state;
    try {
      state=await runtimeValue(cdp,sessionId,'({ready:Boolean(window.__gps3dRenderReady),error:window.__gps3dRenderError||null})',5000);
    } catch {}
    if(state?.error)throw new Error(state.error);
    if(state?.ready)return;
    await new Promise(resolve => setTimeout(resolve, 500));
  }
  const error = await runtimeValue(cdp, sessionId, 'window.__gps3dRenderError || "La carte Google 3D ne s’est pas initialisée."', 5000).catch(() => 'La page de rendu ne répond pas.');
  throw new Error(error);
}

const options = argumentsMap(process.argv.slice(2));
const chromePath = options.chrome;
const pageUrl = options.url;
// Use a host/path-scoped cookie, never a global header sent to map providers.
const studioSessionCookie = process.env.GPS_STUDIO_SESSION_COOKIE || '';
delete process.env.GPS_STUDIO_SESSION_COOKIE;
const outputDirectory = options.output;
const width = Number(options.width);
const height = Number(options.height);
const totalFrames = Number(options.frames);
const frameRate = Number(options.fps || 30);
const qualityModes = new Set(['quality', 'medium', 'fast']);
const qualityMode = qualityModes.has(options['quality-mode']) ? options['quality-mode'] : 'quality';
const imageFormat = qualityMode === 'quality' ? 'png' : 'jpeg';
const imageExtension = imageFormat === 'jpeg' ? 'jpg' : 'png';
const jpegQuality = qualityMode === 'medium' ? 92 : qualityMode === 'fast' ? 85 : null;

if (!chromePath || !pageUrl || !outputDirectory || !width || !height || !totalFrames) {
  throw new Error('Arguments du rendu Chrome incomplets.');
}

await mkdir(outputDirectory, { recursive: true });
const profileDirectory = await mkdtemp(join(tmpdir(), 'gps-3d-chrome-'));
const chrome = spawn(chromePath, [
  '--headless=new',
  '--remote-debugging-port=0',
  `--user-data-dir=${profileDirectory}`,
  `--window-size=${width},${height}`,
  '--force-device-scale-factor=1',
  '--hide-scrollbars',
  '--no-first-run',
  '--no-default-browser-check',
  '--disable-background-timer-throttling',
  '--disable-backgrounding-occluded-windows',
  '--disable-renderer-backgrounding',
  '--disable-features=CalculateNativeWinOcclusion',
  '--enable-webgl',
  '--enable-gpu',
  '--ignore-gpu-blocklist',
  'about:blank',
], { stdio: ['ignore', 'ignore', 'pipe'] });

let cdp;
let trackingWriter;
let shuttingDown = false;
const stopChrome = () => {
  if (shuttingDown) return;
  shuttingDown = true;
  if (!chrome.killed) chrome.kill('SIGTERM');
};
process.on('SIGTERM', stopChrome);
process.on('SIGINT', stopChrome);

try {
  const devToolsUrl = await waitForDevTools(chrome);
  cdp = new DevToolsConnection(devToolsUrl);
  await cdp.connect();
  const { targetId } = await cdp.call('Target.createTarget', { url: 'about:blank', width, height, newWindow: true, background: false });
  const { sessionId } = await cdp.call('Target.attachToTarget', { targetId, flatten: true });
  await cdp.call('Page.enable', {}, sessionId);
  await cdp.call('Runtime.enable', {}, sessionId);
  await cdp.call('Network.enable', {}, sessionId);
  if (!studioSessionCookie) throw new Error('Session du propriétaire du studio manquante.');
  const studioUrl = new URL(pageUrl);
  await cdp.call('Network.setCookie', {
    name: 'session', value: studioSessionCookie,
    url: studioUrl.origin + '/ui/gps-3d-studio', path: '/ui/gps-3d-studio',
    httpOnly: true, secure: studioUrl.protocol === 'https:', sameSite: 'Lax',
  }, sessionId);
  await cdp.call('Network.setCacheDisabled', { cacheDisabled: false }, sessionId);
  await cdp.call('Emulation.setDeviceMetricsOverride', {
    width,
    height,
    deviceScaleFactor: 1,
    mobile: false,
    screenWidth: width,
    screenHeight: height,
    dontSetVisibleSize: false,
  }, sessionId);
  await cdp.call('Page.navigate', { url: pageUrl }, sessionId);
  await waitForRenderPage(cdp, sessionId);
  if(options.postproduction==='true'){
    const metadata=await runtimeValue(cdp,sessionId,'window.__gps3dTrackingMetadata || null');
    trackingWriter=await createTrackingWriter(outputDirectory,metadata,{width,height,frameRate,totalFrames,imageExtension});
  }
  emit({ event: 'ready', width, height, totalFrames, qualityMode, imageFormat });
  const renderStartedAt = Date.now();
  const recentFrames = [];
  const timingFile = join(outputDirectory, 'render-timings.jsonl');
  await writeFile(timingFile, '');

  for (let index = 0; index < totalFrames; index++) {
    const frameStartedAt = Date.now();
    const frameInfo = await runtimeValue(cdp, sessionId, `window.__gps3dRenderFrame(${index}, ${frameRate})`, 120000);
    const renderMs = Date.now() - frameStartedAt, captureStartedAt = Date.now();
    const capture=()=>cdp.call('Page.captureScreenshot', {
      format: imageFormat,
      ...(imageFormat === 'jpeg' ? { quality: jpegQuality } : {}),
      fromSurface: true,
      captureBeyondViewport: false,
      optimizeForSpeed: true,
    }, sessionId, 30000);
    let screenshot,cameraReadMs=0,cameraRetries=0;
    if(trackingWriter){
      const tracked=await captureTrackingFrame({before:frameInfo?.cameraTracking,capture,
        readCamera:()=>runtimeValue(cdp,sessionId,`window.__gps3dReadTrackingFrame(${index}, ${frameRate})`,10000)});
      screenshot=tracked.screenshot;cameraReadMs=tracked.cameraReadMs;cameraRetries=tracked.retries;
      frameInfo.cameraTracking={...tracked.cameraTracking,capture_sync:{native_pose_checked:true,terrain_waited:!!frameInfo.strict,capture_attempts:cameraRetries+1}};
    }else screenshot=await capture();
    const captureMs = Date.now() - captureStartedAt, writeStartedAt = Date.now();
    const filename = `frame-${String(index).padStart(8, '0')}.${imageExtension}`;
    await writeFile(join(outputDirectory, filename), Buffer.from(screenshot.data, 'base64'));
    const trackingWriteStartedAt=Date.now();
    if(trackingWriter)await trackingWriter.append(frameInfo?.cameraTracking);
    const trackingWriteMs=trackingWriter?Date.now()-trackingWriteStartedAt:0;
    const writeMs = Date.now() - writeStartedAt, lastFrameMs = Date.now() - frameStartedAt;
    recentFrames.push(lastFrameMs);
    if (recentFrames.length > 60) recentFrames.shift();
    const completedFrames = index + 1;
    const elapsedMs = Date.now() - renderStartedAt;
    const averageFrameMs = elapsedMs / completedFrames;
    const recentFrameMs = Math.round(recentFrames.reduce((sum, value) => sum + value, 0) / recentFrames.length);
    const diagnostics = {frame: completedFrames, renderMs, captureMs, writeMs, cameraReadMs, cameraRetries, trackingWriteMs, recentFrameMs, lastFrameMs,
      heapMb: Math.round(Number(frameInfo?.heapBytes || 0) / 1048576), strict: !!frameInfo?.strict};
    if (completedFrames <= 5 || completedFrames % 30 === 0 || completedFrames === totalFrames) {
      await appendFile(timingFile, JSON.stringify(diagnostics) + '\n');
    }
    emit({
      event: 'progress',
      frame: completedFrames,
      totalFrames,
      elapsedMs,
      remainingMs: Math.max(0, Math.round(recentFrameMs * (totalFrames - completedFrames))),
      averageFrameMs: Math.round(averageFrameMs),
      lastFrameMs, recentFrameMs, renderMs, captureMs, writeMs, heapMb: diagnostics.heapMb,
    });
  }

  const renderDurationMs = Date.now() - renderStartedAt;
  if(trackingWriter)await trackingWriter.finish();
  await writeFile(join(outputDirectory, 'render-manifest.json'), JSON.stringify({
    frameRate,
    totalFrames,
    width,
    height,
    durationSec: totalFrames / frameRate,
    qualityMode,
    imageFormat: imageExtension,
    jpegQuality,
    cameraTrackingFile:trackingWriter?.filename || null,
    renderDurationMs,
    averageFrameMs: Math.round(renderDurationMs / totalFrames),
    completedAt: new Date().toISOString(),
  }, null, 2));
  emit({ event: 'done', totalFrames, outputDirectory });
  await cdp.call('Browser.close', {}, undefined, 10000).catch(() => {});
} catch(error) {
  process.stderr.write(`Rendu Chrome : ${error.message}\n`);
  process.exitCode=1;
} finally {
  if(trackingWriter)await trackingWriter.abort().catch(()=>{});
  stopChrome();
  await new Promise(resolve => {
    if (chrome.exitCode !== null) resolve();
    else chrome.once('exit', resolve);
    setTimeout(resolve, 5000);
  });
  await rm(profileDirectory, { recursive: true, force: true });
}
