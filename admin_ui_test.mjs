import test from "node:test";
import assert from "node:assert/strict";
import { webcrypto } from "node:crypto";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const ui = require("./admin_ui/app.js");

test("solveAltchaChallenge solves PBKDF2/SHA-256 challenge matching keyPrefix", async () => {
  const challenge = {
    parameters: {
      algorithm: "PBKDF2/SHA-256",
      nonce: "0102030405060708090a0b0c0d0e0f10",
      salt: "1112131415161718191a1b1c1d1e1f20",
      cost: 100,
      keyLength: 32,
      keyPrefix: "00",
    },
  };
  const solution = await ui.solveAltchaChallenge(challenge, webcrypto.subtle, 5000);
  assert.ok(solution.counter >= 0);
  assert.ok(solution.derivedKey.startsWith("00"));
  assert.equal(solution.derivedKey.length, 64);
});

test("computeBackoffMs caps exponential backoff at 15000ms", () => {
  assert.equal(ui.computeBackoffMs(0), 1000);
  assert.equal(ui.computeBackoffMs(1), 2000);
  assert.equal(ui.computeBackoffMs(2), 4000);
  assert.equal(ui.computeBackoffMs(3), 8000);
  assert.equal(ui.computeBackoffMs(4), 15000);
  assert.equal(ui.computeBackoffMs(8), 15000);
});

test("dashboard controller handles SSE bootstrap, tick, disconnect reconnect, and 401 expiry", async () => {
  const sources = [];
  const timers = [];
  const states = [];
  const ticks = [];
  const authLostMsgs = [];

  class FakeEventSource {
    constructor(url) {
      this.url = url;
      this.readyState = 1;
      this.listeners = new Map();
      this.closed = false;
      sources.push(this);
    }
    addEventListener(name, fn) {
      this.listeners.set(name, fn);
    }
    emit(name, data) {
      const fn = this.listeners.get(name);
      if (fn) fn({ data: JSON.stringify(data) });
    }
    close() {
      this.closed = true;
      this.readyState = 2;
    }
  }

  let sessionStatus = 200;
  const ctrl = ui.createDashboardController({
    fetch: async () => ({ status: sessionStatus, ok: sessionStatus === 200 }),
    createEventSource: (url) => new FakeEventSource(url),
    setTimeout: (fn, ms) => {
      const id = timers.length + 1;
      timers.push({ id, fn, ms, cleared: false });
      return id;
    },
    clearTimeout: (id) => {
      const t = timers.find((x) => x.id === id);
      if (t) t.cleared = true;
    },
    onConnectionChange: (text, level) => states.push({ text, level }),
    onTick: (tick) => ticks.push(tick),
    onAuthLost: (msg) => authLostMsgs.push(msg),
  });

  ctrl.state.authenticated = true;
  ctrl.connectStream();
  assert.equal(sources.length, 1);

  sources[0].emit("bootstrap", { ticks: [{ seq: 1 }, { seq: 2 }] });
  assert.equal(ctrl.state.liveTicks.length, 2);
  assert.equal(states.at(-1).text, "LIVE SSE");

  sources[0].emit("tick", { seq: 3 });
  assert.equal(ctrl.state.liveTicks.length, 3);
  assert.equal(ticks.at(-1).seq, 3);

  // Simulate transient disconnect (readyState === 2 CLOSED, session still 200).
  sources[0].readyState = 2;
  await sources[0].onerror();
  assert.equal(timers.length, 1);
  assert.equal(timers[0].ms, 1000);
  assert.match(states.at(-1).text, /^RECONNECTING/);

  // Reconnect timer fires and creates a new EventSource.
  timers[0].fn();
  assert.equal(sources.length, 2);
  sources[1].emit("tick", { seq: 4 });
  assert.equal(states.at(-1).text, "LIVE SSE");
  assert.equal(ctrl.state.reconnectAttempt, 0);

  // Simulate session expiration/revocation (401 on /admin/api/session).
  sessionStatus = 401;
  sources[1].readyState = 2;
  await sources[1].onerror();
  assert.equal(ctrl.state.authenticated, false);
  assert.equal(states.at(-1).text, "SESSION EXPIRED");
  assert.equal(authLostMsgs.length, 1);
});
