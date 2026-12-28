// 反向桥：把「被动等待连接」的本地 MCP 服务，接到小智云的 MCP 接入点上
//
// 链路：小智云  wss://api.xiaozhi.me/mcp/?token=...  ──拨号──>  本进程  ──>  ws://127.0.0.1:PORT
// 本文件即入口：先在同进程里拉起 server.js（被动 MCP 服务），再做反向桥，
// 因此 Railway 的启动命令用 `node bridge.js` 即可，不需要额外进程管理。
// 先连本地、再连云端：云端连上后会立刻发 initialize，本地没就绪就会丢掉握手。
import './server.js';
import WebSocket from 'ws';

const CLOUD_URL = (process.env.MCP_ENDPOINT || '').trim();
const LOCAL_URL = (process.env.LOCAL_MCP_URL || `ws://127.0.0.1:${process.env.PORT || 8765}`).trim();
const RETRY_MS = 5000;
const LOCAL_RETRY_MS = 1000;
const PING_MS = 25000;

const log = (...args) => console.log('[bridge]', ...args);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const maskUrl = (u) => u.replace(/token=[^&]+/, 'token=***');

if (!CLOUD_URL) {
  log('未配置 MCP_ENDPOINT，跳过反向桥（仅运行本地 MCP 服务）');
} else if (!/^wss?:\/\//.test(CLOUD_URL)) {
  log('MCP_ENDPOINT 必须以 wss:// 开头，当前值无效');
} else {
  log('上游接入点:', maskUrl(CLOUD_URL));
  log('下游本地服务:', LOCAL_URL);
  main();
}

// 连接本地 MCP 服务，成功返回已连接的 ws；失败持续重试
function openLocal() {
  return new Promise((resolve) => {
    const tryOnce = () => {
      const ws = new WebSocket(LOCAL_URL, { perMessageDeflate: false });
      ws.once('open', () => resolve(ws));
      ws.once('error', () => setTimeout(tryOnce, LOCAL_RETRY_MS));
    };
    tryOnce();
  });
}

// 建立一轮「云端 ↔ 本地」双向转发，直到任意一端断开
async function runOnce() {
  const local = await openLocal();
  log('本地 MCP 服务已就绪');

  const cloud = new WebSocket(CLOUD_URL, { perMessageDeflate: false });
  let done = false;

  return new Promise((resolve) => {
    const finish = (reason) => {
      if (done) return;
      done = true;
      clearInterval(pingTimer);
      log(`连接结束（${reason}）`);
      try { cloud.terminate(); } catch {}
      try { local.terminate(); } catch {}
      resolve();
    };

    // 保活：部分网关 60 秒无数据就断链
    const pingTimer = setInterval(() => {
      if (cloud.readyState === 1) cloud.ping();
    }, PING_MS);

    cloud.on('open', () => log('已连上小智接入点，开始转发'));

    cloud.on('message', (data) => {
      const text = data.toString();
      try {
        const msg = JSON.parse(text);
        if (msg.method) {
          const p = msg.params || {};
          let extra = p.name ? ` (${p.name})` : '';
          if (p.arguments) {
            let args = JSON.stringify(p.arguments);
            if (args.length > 120) args = args.slice(0, 120) + '…';
            extra += ' ' + args;
          }
          log(`云端 → 本地: ${msg.method}${extra}`);
        }
      } catch {}
      if (local.readyState === 1) local.send(text);
      else log('本地服务不可用，丢弃云端消息');
    });

    local.on('message', (data) => {
      if (cloud.readyState === 1) cloud.send(data.toString());
    });

    cloud.on('close', () => finish('云端断开'));
    cloud.on('error', (e) => finish('云端错误: ' + e.message));
    local.on('close', () => finish('本地服务断开'));
    local.on('error', (e) => finish('本地错误: ' + e.message));
  });
}

async function main() {
  for (;;) {
    try {
      await runOnce();
    } catch (e) {
      log('转发异常:', e.message);
    }
    log(`${RETRY_MS / 1000} 秒后重连`);
    await sleep(RETRY_MS);
  }
}

process.on('SIGTERM', () => {
  log('收到 SIGTERM，退出');
  process.exit(0);
});
