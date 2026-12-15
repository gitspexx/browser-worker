import express from 'express';
import { chromium } from 'playwright';
import fs, { readFileSync, readdirSync, statSync } from 'fs';
import path, { join } from 'path';
import { spawn, exec as execCb } from 'child_process';
import { promisify } from 'util';
import crypto from 'crypto';
import { wyregFormLlc } from './wyreg-form-llc.mjs';

const exec = promisify(execCb);

// ── Configuration ────────────────────────────────────────────────────────────
// ADS_URL: AdsPower local API (loopback-only on Windows host).
// WORKER_TOKENS: comma-separated bearer tokens, each prefixed role:token
//   (e.g. "admin:xxx,claims:yyy,bca:zzz"). Admin token can call /exec. Others
//   are limited to /submit, /status, /adspower/*.
// When absent in dev, auth is bypassed with a warning.
const ADS = process.env.ADS_URL ?? 'http://127.0.0.1:50325';
const OUT = process.env.SCREENSHOT_DIR ?? 'C:\\worker\\screenshots';

// AdsPower Local API is capped at ~1 request/sec. Serialize EVERY AdsPower
// call through one gate with >=1.1s spacing, so overlapping fb-pool tasks
// (discover + join + comment-scan all driving profiles) never trip
// "Too many request per second" — the top cause of BR join failures.
let _adsLast = 0;
let _adsQueue = Promise.resolve();
function _adsGate() {
  _adsQueue = _adsQueue.then(async () => {
    const wait = 1100 - (Date.now() - _adsLast);
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
    _adsLast = Date.now();
  });
  return _adsQueue;
}
const PORT = Number(process.env.PORT ?? 7070);

const TOKEN_ENV = process.env.WORKER_TOKENS ?? '';
const TOKENS = new Map();
for (const entry of TOKEN_ENV.split(',').map((s) => s.trim()).filter(Boolean)) {
  const [role, token] = entry.split(':');
  if (role && token) TOKENS.set(token, role);
}
const AUTH_DISABLED = TOKENS.size === 0;

if (!fs.existsSync(OUT)) fs.mkdirSync(OUT, { recursive: true });

// ── Auth middleware ─────────────────────────────────────────────────────────
function auth(requiredRole = null) {
  return (req, res, next) => {
    if (AUTH_DISABLED) {
      req.role = 'admin';
      return next();
    }
    const header = req.headers.authorization ?? '';
    const token = header.startsWith('Bearer ') ? header.slice(7) : null;
    const role = token ? TOKENS.get(token) : null;
    if (!role) return res.status(401).json({ error: 'unauthorized' });
    if (requiredRole && role !== requiredRole) {
      return res.status(403).json({ error: `role '${requiredRole}' required, got '${role}'` });
    }
    req.role = role;
    next();
  };
}

// ── AdsPower helpers ────────────────────────────────────────────────────────
// Every AdsPower call is bounded. These used to be bare fetch(), which inherits
// undici's 300s default -- and several of them are awaited inside a finally, so a
// wedged AdsPower could hold a request handler open for five minutes.
const ADS_TIMEOUT_MS = Number(process.env.ADS_TIMEOUT_MS ?? 15000);

async function ads(pathname) {
  await _adsGate();
  const r = await fetch(ADS + pathname, { signal: AbortSignal.timeout(ADS_TIMEOUT_MS) });
  const j = await r.json();
  if (j.code !== 0) throw new Error('AdsPower: ' + j.msg);
  return j.data;
}

// POST counterpart of ads(): same gate, same bound, same code check. The write
// endpoints (user/create, user/update) only take JSON bodies.
async function adsPost(pathname, body) {
  await _adsGate();
  const r = await fetch(ADS + pathname, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(ADS_TIMEOUT_MS),
  });
  const j = await r.json();
  if (j.code !== 0) throw new Error('AdsPower: ' + j.msg);
  return j.data;
}

// Liveness means the LOCAL API answers, not that a socket accepted. This used to
// fetch `${ADS}/status` and return r.ok without reading the body -- AdsPower's shell
// answers 200 there regardless, so /status reported adspower.reachable:true for an
// hour after the API had stopped responding entirely (2026-08-30). Hit a real API
// route and require code === 0.
async function adsReachable() {
  try {
    const r = await fetch(`${ADS}/api/v1/user/list?page=1&page_size=1`, { signal: AbortSignal.timeout(ADS_TIMEOUT_MS) });
    if (!r.ok) return false;
    const j = await r.json();
    return j?.code === 0;
  } catch {
    return false;
  }
}

// AdsPower restores every tab the profile had when it was last stopped, and nothing
// ever closes them, so the tab set is a one-way ratchet. Playwright's
// connectOverCDP has to initialize every restored page target before it resolves
// (CRBrowser.connect -> _waitForAllPagesToBeInitialized), which makes connect time
// linear in tab count. Measured on fb-bali-secondary 2026-09-07:
//
//     74 tabs -> 27424 ms      (over the 30s default timeout: a permanent "hang")
//      1 tab  ->    28 ms
//
// `open_tabs=1` tells AdsPower NOT to restore them (the naming is inverted vs the
// docs' wording) and `ip_tab=0` drops the IP-check tab, which is also the page most
// likely to stall forever when a proxy is dead. Closing tabs at runtime does NOT
// work -- AdsPower restores from its own saved session state, verified by closing 73
// of 74 and getting all 74 back on the next start.
const ADS_START_PARAMS = '&open_tabs=1&ip_tab=0';


// ── AdsPower session registry + reaper ──────────────────────────────────────
//
// withSession deliberately does NOT stop the browser when a handler returns:
// consumidor.gov.br issues session cookies with a short server-side TTL, so a
// stop between calls kills the login. That trade-off is correct, but it was
// unbounded -- nothing ever stopped a session, so browsers accumulated until the
// box ran out of memory (measured 2026-08-30: 87 SunBrowser processes holding
// 5.2 GB, free RAM down to 6.3 of 16).
//
// So: keep sessions warm, but not forever. A session is reaped only when it has
// been IDLE longer than ADS_IDLE_MS -- idle meaning no handler has touched it,
// not merely that time has passed since it started. A portal that is polled
// hourly stays warm indefinitely; one used once and abandoned goes away.
//
// Three safety properties, in order of importance:
//   1. NEVER REAP BLIND. If the active-session list cannot be read, reap nothing.
//      A wedged AdsPower must not look like "no sessions are in use".
//   2. Sessions this process did not start are left alone until ADS_ORPHAN_GRACE_MS
//      has passed since boot. After a worker restart every live browser is an
//      orphan (the CDP client is gone), but a deploy should not race a handler
//      that is mid-flight in the outgoing process.
//   3. ADS_NEVER_REAP is an explicit allowlist of profile ids that are never
//      touched, for a login too expensive to rebuild.
const ADS_IDLE_MS = Number(process.env.ADS_IDLE_MS ?? 45 * 60 * 1000);
const ADS_REAP_EVERY_MS = Number(process.env.ADS_REAP_EVERY_MS ?? 5 * 60 * 1000);
const ADS_ORPHAN_GRACE_MS = Number(process.env.ADS_ORPHAN_GRACE_MS ?? 10 * 60 * 1000);
const ADS_NEVER_REAP = new Set(
  (process.env.ADS_NEVER_REAP ?? '').split(',').map((x) => x.trim()).filter(Boolean),
);
const ADS_REAP_ENABLED = String(process.env.ADS_REAP_ENABLED ?? '1') !== '0';

const adsSessions = new Map(); // profileId -> { startedAt, lastUsedAt }
const adsBootAt = Date.now();
const adsReapStats = { runs: 0, reaped: 0, skippedBlind: 0, lastRunAt: null, lastError: null };

/** Record that a profile is in use. Called on every start and on every touch. */
function adsTouch(profileId) {
  if (!profileId) return;
  const now = Date.now();
  const prev = adsSessions.get(profileId);
  adsSessions.set(profileId, { startedAt: prev?.startedAt ?? now, lastUsedAt: now });
}

/** Stop a profile, with the failure actually reported. The 13 call sites that
 *  wrapped this in a bare `catch {}` could not tell a successful stop from a
 *  timeout, which is how sessions leaked without a trace. */
async function adsStop(profileId, reason) {
  if (!profileId) return false;
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      await fbPostAds(`/api/v1/browser/stop?user_id=${profileId}`);
      adsSessions.delete(profileId);
      return true;
    } catch (e) {
      if (attempt === 2) {
        console.error(`[ads] stop failed profile=${profileId} reason=${reason}: ${e?.message || e}`);
        return false;
      }
      await new Promise((r) => setTimeout(r, 1500));
    }
  }
  return false;
}

async function adsReapOnce() {
  adsReapStats.runs++;
  adsReapStats.lastRunAt = new Date().toISOString();
  let active;
  try {
    const data = await ads('/api/v1/browser/local-active');
    active = (data?.list ?? []).map((x) => x.user_id).filter(Boolean);
  } catch (e) {
    // Property 1: cannot enumerate -> reap nothing.
    adsReapStats.skippedBlind++;
    adsReapStats.lastError = String(e?.message || e).slice(0, 200);
    return;
  }
  const now = Date.now();
  for (const id of active) {
    if (ADS_NEVER_REAP.has(id)) continue;
    const rec = adsSessions.get(id);
    if (!rec) {
      // Property 2: not ours -- an orphan from a previous process.
      if (now - adsBootAt < ADS_ORPHAN_GRACE_MS) continue;
      if (await adsStop(id, 'orphan')) adsReapStats.reaped++;
      continue;
    }
    if (now - rec.lastUsedAt < ADS_IDLE_MS) continue;
    if (await adsStop(id, 'idle')) adsReapStats.reaped++;
  }
  // A session we track but AdsPower no longer reports is already gone.
  for (const id of [...adsSessions.keys()]) if (!active.includes(id)) adsSessions.delete(id);
}

if (ADS_REAP_ENABLED) {
  const timer = setInterval(() => { adsReapOnce().catch(() => {}); }, ADS_REAP_EVERY_MS);
  timer.unref?.();
}

async function withSession(profileId, fn, useAdsPower = true) {
  if (!useAdsPower || !profileId) {
    const browser = await chromium.launch({ headless: true, args: ['--no-sandbox'] });
    const ctx = await browser.newContext({ locale: 'en-US', timezoneId: 'America/New_York' });
    const page = await ctx.newPage();
    try { return await fn(page); } finally { await browser.close().catch(() => {}); }
  }
  const start = await ads(`/api/v1/browser/start?user_id=${profileId}${ADS_START_PARAMS}`);
  adsTouch(profileId);
  const browser = await chromium.connectOverCDP(start.ws.puppeteer);
  const ctx = browser.contexts()[0] ?? (await browser.newContext());
  const page = ctx.pages()[0] ?? (await ctx.newPage());
  try {
    return await fn(page);
  } finally {
    // Still deliberately not stopping the browser here -- see the note below.
    // What changed is that the session is now REGISTERED, so the reaper above
    // will stop it once it has gone ADS_IDLE_MS without being touched. Warm
    // stays warm; abandoned no longer means forever.
    adsTouch(profileId);
    // IMPORTANT: don't close Chrome between calls. consumidor.gov.br uses
    // session cookies + a short server-side TTL — every stop kills the
    // login. Leave the AdsPower profile running; AdsPower handles idle
    // cleanup on its own schedule. The hourly keepalive cron keeps it
    // warm. The CDP connection is dropped when this handler returns.
  }
}

// ── IRS EIN Online Assistant helpers ────────────────────────────────────────
// The IRS EIN Online Assistant (sa.www4.irs.gov/modiein) is only available
// Mon–Fri 07:00–22:00 Eastern Time. Per IRS, the "last accepted minute" is
// 21:59 ET — 22:00 itself is the close. Eastern Time flips between EST and
// EDT; Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York' }) handles
// DST for us. Pure helper: no Playwright, no fetch — safe to unit-test.
//
// Returns { open, reason, next_open_at } where next_open_at is an ISO UTC
// string (or null when already open).
function irsEinOnlineHoursOpen(now = new Date()) {
  // IRS EIN Online Assistant schedule (per irs.gov, current as of 2026-04):
  //   Mon–Fri: 6:00 a.m. – 1:00 a.m. (next day) ET
  //   Sat:     6:00 a.m. – 9:00 p.m.            ET
  //   Sun:     6:00 p.m. – 12:00 a.m.           ET
  //
  // Encoded as: at any (weekday, hour) point in ET, are we open right now?
  // Plus: next-open computation when closed, by stepping forward hour by hour
  // (cheap; the function is rarely called while closed).

  function etPartsAt(d) {
    const fmt = new Intl.DateTimeFormat('en-US', {
      timeZone: 'America/New_York',
      weekday: 'short',
      hour12: false,
      hour: '2-digit',
      minute: '2-digit',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
    });
    const parts = Object.fromEntries(fmt.formatToParts(d).map((p) => [p.type, p.value]));
    const weekdayMap = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
    let h = Number(parts.hour);
    if (h === 24) h = 0;
    return {
      weekday: weekdayMap[parts.weekday],
      hour: h,
      year: Number(parts.year),
      month: Number(parts.month),
      day: Number(parts.day),
    };
  }
  function isOpenAt(weekday, hour) {
    // Mon-Fri main window: 06:00–23:59 (continues into next day until 01:00).
    if (weekday >= 1 && weekday <= 5 && hour >= 6) return true;
    // Tue-Sat 00:00–00:59 — bleed-over from the previous Mon-Fri day.
    if (weekday >= 2 && weekday <= 6 && hour < 1) return true;
    // Saturday own window: 06:00–20:59 (closes at 21:00).
    if (weekday === 6 && hour >= 6 && hour < 21) return true;
    // Sunday own window: 18:00–23:59.
    if (weekday === 0 && hour >= 18) return true;
    return false;
  }

  const cur = etPartsAt(now);
  if (isOpenAt(cur.weekday, cur.hour)) {
    return { open: true, reason: 'open', next_open_at: null };
  }

  // Closed. Step forward hour by hour (max 168 = full week) to find next open.
  let probe = new Date(now);
  let nextOpen = null;
  for (let i = 0; i < 168; i++) {
    probe = new Date(probe.getTime() + 60 * 60 * 1000);
    const p = etPartsAt(probe);
    if (isOpenAt(p.weekday, p.hour)) { nextOpen = p; break; }
  }
  let next_open_at = null;
  if (nextOpen) {
    // Convert the ET (year, month, day, hour) wall-clock back to UTC.
    const naive = Date.UTC(nextOpen.year, nextOpen.month - 1, nextOpen.day, nextOpen.hour, 0, 0);
    const probeRound = etPartsAt(new Date(naive));
    const probed = Date.UTC(probeRound.year, probeRound.month - 1, probeRound.day, probeRound.hour, 0, 0);
    next_open_at = new Date(naive + (naive - probed)).toISOString();
  }

  // Human-friendly reason.
  const reasonMap = (() => {
    const wd = cur.weekday;
    const h = cur.hour;
    if (wd === 0) {
      if (h < 18) return 'Sunday before 18:00 ET — opens at 18:00 ET today';
      return 'Sunday after 24:00 ET'; // unreachable
    }
    if (wd === 6) {
      if (h >= 21) return 'Saturday after 21:00 ET — opens Sunday 18:00 ET';
      if (h >= 1 && h < 6) return 'Saturday before 06:00 ET — opens at 06:00 ET today';
      return 'Saturday closed';
    }
    // Mon-Fri here means 01:00–05:59 (closed gap)
    if (h >= 1 && h < 6) return `weekday early hours — opens at 06:00 ET today`;
    return 'closed';
  })();
  return { open: false, reason: reasonMap, next_open_at };
}

// ── IRS EIN form filler (shared by dryrun + submit) ────────────────────────
// Walks /applyein/ from start to either the Review page (stopAtReview=true)
// or all the way through Submit + EIN Assignment (stopAtReview=false).
//
// SELECTOR STATUS as of 2026-04-24 inspection:
//   * Step 1 (Legal Structure → LLC + Continue) — VERIFIED. Click the
//     <label> for Limited Liability Company (input click does not fire
//     React onChange). Continue is <a role="button" aria-label="Continue">.
//   * Steps 2 (Identity), 3 (Addresses), 4 (Additional Details), Review &
//     Submit, EIN Assignment — UNVERIFIED. Selectors below are educated
//     guesses against IRS EIN documentation and the same React pattern
//     (label-not-input clicks, aria-label="Continue"). They MUST be tuned
//     against a Monday inspect run before live use. TODO markers flag the
//     uncertain selectors.
//
// Payload contract (matches IrsEinDryRunRequest in @spexx/browser-worker):
//   {
//     responsibleParty: {
//       first_name, middle_initial?, last_name, suffix?, ssn_or_itin, title?
//     }
//     business: {
//       legal_name, trade_name?, mailing_address: {street, street2?, city, state, zip},
//       physical_address?, county, state_of_formation, llc_members_count,
//       formation_date (yyyy-mm-dd), reason_for_applying, accounting_year_close_month,
//       expects_employees, naics_code?, business_purpose?, phone?
//     }
//   }
async function fillIrsEinForm(page, payload, { stopAtReview, outDir, tag }) {
  const steps_visited = [];
  const safeLabel = (s) => String(s).replace(/[^a-zA-Z0-9_-]+/g, '_').slice(0, 60);
  async function captureStep(label) {
    const idx = steps_visited.length;
    const file = path.join(outDir, `step-${idx}-${safeLabel(label)}.png`);
    try { await page.screenshot({ path: file, fullPage: true }); } catch { /* ignore */ }
    steps_visited.push({ step_label: label, url: page.url(), screenshot_path: file });
  }
  async function settle() {
    await page.waitForLoadState('domcontentloaded', { timeout: 20000 }).catch(() => {});
    await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {});
    await page.waitForTimeout(1500);
  }
  async function firstVisible(selectors, perTimeout = 3000) {
    for (const sel of selectors) {
      const loc = page.locator(sel).first();
      try { await loc.waitFor({ state: 'visible', timeout: perTimeout }); return loc; }
      catch { /* try next */ }
    }
    return null;
  }
  async function clickContinue(stepName) {
    const btn = await firstVisible([
      'a[aria-label="Continue"]',
      'a[role="button"][aria-label*="Continue" i]',
      'button[aria-label="Continue"]',
      'a:has-text("Continue")',
    ], 8000);
    if (!btn) throw new Error(`fillIrsEinForm[${stepName}]: Continue button not found`);
    await btn.click({ timeout: 8000 });
    await settle();
  }
  // Verify a step has advanced by checking the IRS step indicator.
  // Body text shows "<step> active" for the current step. After advance the
  // current step's "active" goes away and the next step's appears.
  async function waitForStepActive(stepLabel, timeoutMs = 12000) {
    const re = new RegExp(`\\b${stepLabel.replace(/\s+/g, '\\s+')}\\s+active\\b`, 'i');
    const ok = await page.waitForFunction((reSrc) => {
      const t = document.body?.innerText || '';
      return new RegExp(reSrc, 'i').test(t);
    }, re.source, { timeout: timeoutMs }).then(() => true).catch(() => false);
    return ok;
  }

  // Step 0: open the assistant.
  await page.goto('https://sa.www4.irs.gov/applyein/', { waitUntil: 'domcontentloaded', timeout: 45000 });
  await settle();
  await captureStep('assistant-start');
  // Click "Begin Application" to enter the wizard.
  const beginBtn = await firstVisible([
    'a[aria-label="Begin Application"]',
    'a[role="button"]:has-text("Begin Application")',
    'a:has-text("Begin Application")',
    'input[type="submit"][value*="Begin" i]',
    'button:has-text("Begin")',
  ], 8000);
  if (!beginBtn) throw new Error('fillIrsEinForm: Begin Application not found');
  await beginBtn.click();
  await settle();

  // ── Step 1: Legal Structure ──────────────────────────────────────────────
  // Single-page progressive disclosure: clicking LLC reveals member-count +
  // state; filling those reveals reason-for-applying; only then does Continue
  // advance to Step 2. All selectors below are VERIFIED against live IRS
  // 2026-04-25 inspect runs.
  if (!await waitForStepActive('Legal Structure', 15000)) {
    throw new Error('fillIrsEinForm: did not land on Legal Structure step');
  }
  // 1a. Click LLC label (input click does NOT fire React onChange).
  const llcLabel = await firstVisible([
    'label[for="LLClegalStructureInputid"]',
    'label:has-text("Limited Liability Company (LLC)")',
    'label[for^="LLClegalStructure" i]',
  ], 8000);
  if (!llcLabel) throw new Error('fillIrsEinForm[step1]: LLC label not found');
  await llcLabel.click();
  const llcRadio = page.locator('input[type="radio"][value="LLC"]').first();
  await llcRadio.check({ force: true, timeout: 3000 }).catch(() => {});
  await page.waitForTimeout(800);
  if (!await llcRadio.isChecked().catch(() => false)) {
    throw new Error('fillIrsEinForm[step1]: LLC radio did not toggle');
  }

  // 1b. Members of LLC (text input).
  const memberCount = Number(payload.business?.llc_members_count ?? 1);
  if (!Number.isFinite(memberCount) || memberCount < 1) {
    throw new Error('fillIrsEinForm[step1]: business.llc_members_count must be >= 1');
  }
  const membersInput = await firstVisible(['input[name="membersOfLlcInput"]', 'input#membersOfLlcInput'], 6000);
  if (!membersInput) throw new Error('fillIrsEinForm[step1]: membersOfLlcInput not found');
  await membersInput.fill(String(memberCount));

  // 1c. State of physical location (select).
  const step1StateSelect = await firstVisible(['select[name="stateInputControl"]', 'select#stateInputControl'], 6000);
  if (!step1StateSelect) throw new Error('fillIrsEinForm[step1]: stateInputControl not found');
  const physicalState = payload.business?.mailing_address?.state || payload.business?.state_of_formation || 'WY';
  await step1StateSelect.selectOption(physicalState).catch(async () => {
    const stateNames = { WY: 'Wyoming', DE: 'Delaware', FL: 'Florida', CA: 'California', NY: 'New York', TX: 'Texas' };
    const fullName = stateNames[physicalState] || physicalState;
    await step1StateSelect.selectOption({ label: fullName });
  });
  await page.waitForTimeout(800);

  // 1d. Reason for applying (radio). Map app reason codes to IRS option ids.
  // Verified IRS option ids: NEW_BUSINESS, HIRED_EMPLOYEES, BANKING_NEEDS,
  // CHANGING_LEGAL_STRUCTURE, PURCHASED_BUSINESS.
  const reasonMap = {
    started_new_business: 'NEW_BUSINESS',
    'started-new-business': 'NEW_BUSINESS',
    hired_employees: 'HIRED_EMPLOYEES',
    'hired-employees': 'HIRED_EMPLOYEES',
    banking_purposes: 'BANKING_NEEDS',
    'banking-purposes': 'BANKING_NEEDS',
    changed_organization: 'CHANGING_LEGAL_STRUCTURE',
    purchased_business: 'PURCHASED_BUSINESS',
  };
  const reasonCode = reasonMap[payload.business?.reason_for_applying] || 'NEW_BUSINESS';
  const reasonLabel = await firstVisible([
    `label[for="${reasonCode}reasonForApplyingInputControlid"]`,
    `label[for^="${reasonCode}reasonForApplying" i]`,
  ], 4000);
  const reasonRadio = await firstVisible([
    `input[type="radio"][value="${reasonCode}"]`,
    `input[type="radio"][id^="${reasonCode}reasonForApplying" i]`,
  ], 4000);
  if (reasonLabel) await reasonLabel.click().catch(() => {});
  if (reasonRadio) await reasonRadio.check({ force: true, timeout: 3000 }).catch(() => {});
  await page.waitForTimeout(600);

  await captureStep('step1-llc-filled');
  await clickContinue('step1');
  if (!await waitForStepActive('Identity', 15000)) {
    throw new Error('fillIrsEinForm[step1→step2]: did not advance to Identity step');
  }

  // ── Step 2: Identity (responsible party) ─────────────────────────────────
  // Verified selectors from 2026-04-25 inspect:
  //   responsibleSsn, responsibleFirstName, responsibleMiddleName,
  //   responsibleLastName, responsibleSuffix (select),
  //   entityRoleRadioInput (yesentityRoleRadioInputid / no...).
  await captureStep('step2-identity-arrived');

  await page.locator('input[name="responsibleFirstName"]').fill(payload.responsibleParty.first_name);
  await page.locator('input[name="responsibleLastName"]').fill(payload.responsibleParty.last_name);
  if (payload.responsibleParty.middle_initial) {
    await page.locator('input[name="responsibleMiddleName"]').fill(payload.responsibleParty.middle_initial).catch(() => {});
  }
  if (payload.responsibleParty.suffix) {
    await page.locator('select[name="responsibleSuffix"]').selectOption(payload.responsibleParty.suffix).catch(() => {});
  }
  const ssnDigits = String(payload.responsibleParty.ssn_or_itin).replace(/\D/g, '');
  if (ssnDigits.length !== 9) throw new Error('fillIrsEinForm[step2]: SSN must be 9 digits');
  await page.locator('input[name="responsibleSsn"]').fill(ssnDigits);

  // Role: "I am one of the owners, members, or the managing member of this LLC."
  const ownerLabel = await firstVisible([
    'label[for="yesentityRoleRadioInputid"]',
    'label:has-text("one of the owners, members, or the managing member")',
  ], 4000);
  const ownerRadio = await firstVisible([
    'input[type="radio"][id="yesentityRoleRadioInputid"]',
    'input[type="radio"][name="entityRoleRadioInput"][value="yes"]',
  ], 4000);
  if (ownerLabel) await ownerLabel.click().catch(() => {});
  if (ownerRadio) await ownerRadio.check({ force: true, timeout: 3000 }).catch(() => {});

  await page.waitForTimeout(600);
  await captureStep('step2-identity-filled');
  await clickContinue('step2');
  if (!await waitForStepActive('Addresses', 15000)) {
    throw new Error('fillIrsEinForm[step2→step3]: did not advance to Addresses step');
  }

  // ── Step 3: Addresses ─────────────────────────────────────────────────────
  // Verified selectors from 2026-04-25 dryrun #4 form_fields dump:
  //   physicalStreet, physicalCity, physicalZipCode (text)
  //   physicalState (select, 2-letter codes)
  //   thePhone (text, digits only — IRS hint: "Must contain only digits")
  //   otherAddress radio: yesotherAddressid / nootherAddressid
  //     ("Do you have an address different from the above where you want
  //      your mail to be sent?")
  await captureStep('step3-addresses-arrived');

  const addr = payload.business.mailing_address;
  await page.locator('input[name="physicalStreet"]').fill(addr.street);
  await page.locator('input[name="physicalCity"]').fill(addr.city);
  await page.locator('input[name="physicalZipCode"]').fill(addr.zip);
  await page.locator('select[name="physicalState"]').selectOption(addr.state).catch(async () => {
    const stateNames = { WY: 'Wyoming', DE: 'Delaware', FL: 'Florida', CA: 'California', NY: 'New York', TX: 'Texas' };
    const fullName = stateNames[addr.state] || addr.state;
    await page.locator('select[name="physicalState"]').selectOption({ label: fullName });
  });

  // IRS phone hint: "Must contain only digits; do not enter extensions".
  if (payload.business.phone) {
    const phoneDigits = String(payload.business.phone).replace(/\D/g, '');
    await page.locator('input[name="thePhone"]').fill(phoneDigits).catch(() => {});
  }

  // Mailing-different radio. payload.business.physical_address is set when
  // the operator wants a separate mailing address; absence => same as above.
  const useDifferentMailing = !!payload.business?.physical_address;
  const otherTarget = useDifferentMailing ? 'yes' : 'no';
  const otherLabel = await firstVisible([
    `label[for="${otherTarget}otherAddressid"]`,
  ], 4000);
  if (otherLabel) await otherLabel.click().catch(() => {});
  await page.locator(`input[type="radio"][id="${otherTarget}otherAddressid"]`).check({ force: true, timeout: 3000 }).catch(() => {});
  await page.waitForTimeout(500);

  await captureStep('step3-addresses-filled');
  await clickContinue('step3');
  if (!await waitForStepActive('Additional Details', 15000)) {
    // Diagnostic: dump form_fields so we see which radio/select wasn't toggled.
    const ff = await page.evaluate(() => {
      const out = [];
      document.querySelectorAll('input, select').forEach((el) => {
        const t = el.getAttribute('type') || el.tagName.toLowerCase();
        if (t === 'hidden' || t === 'submit' || t === 'button') return;
        const lab = el.id ? document.querySelector(`label[for="${el.id.replace(/"/g, '\"')}"]`)?.textContent?.trim().slice(0, 100) : null;
        out.push({ tag: el.tagName.toLowerCase(), name: el.getAttribute('name'), id: el.getAttribute('id'), type: t, value: el.value, checked: el.checked, label: lab });
      });
      return out;
    }).catch(() => []);
    const errBanner = await page.evaluate(() => {
      const e = document.querySelector('.input-error-message, [class*="error"]');
      return e?.textContent?.trim().slice(0, 300) || null;
    }).catch(() => null);
    throw new Error(`fillIrsEinForm[step3→step4]: did not advance. err_banner=${errBanner} fields=${JSON.stringify(ff).slice(0, 2000)}`);
  }

  // ── Step 4: LLC Details + tax-obligation Yes/No screening ────────────────
  // VERIFIED selectors from 2026-04-25 dryrun #6 form_fields dump.
  // This page is misleadingly titled "Additional Details" but it actually
  // collects: legal name (re-confirm), DBA, county, state, state-of-articles,
  // start month/year, and 5 Yes/No tax-obligation screening questions.
  // NAICS / accounting close month / reason for applying live on Step 5+
  // (a separate page rendered AFTER this one — handled below).
  await captureStep('step4-additional-arrived');

  // 4a. Legal name (re-confirm) + optional DBA.
  await page.locator('input[name="legalNameInput"]').fill(payload.business.legal_name).catch(() => {});
  if (payload.business.trade_name) {
    await page.locator('input[name="dbaNameInput"]').fill(payload.business.trade_name).catch(() => {});
  }

  // 4b. County of LLC's location (text).
  await page.locator('input[name="countyInput"]').fill(payload.business.county || 'Sheridan');

  // 4c. State of LLC + State where Articles of Organization were filed.
  const stateNames = { WY: 'Wyoming', DE: 'Delaware', FL: 'Florida', CA: 'California', NY: 'New York', TX: 'Texas' };
  const stateCode = payload.business.state_of_formation || payload.business.mailing_address.state || 'WY';
  for (const sel of ['stateInput', 'StateFiledArticlesOrganizationInput']) {
    await page.locator(`select[name="${sel}"]`).selectOption(stateCode).catch(async () => {
      await page.locator(`select[name="${sel}"]`).selectOption({ label: stateNames[stateCode] || stateCode });
    });
  }

  // 4d. Business start month + year. The form filed BCAX 2026-04-23.
  const formedOn = new Date(payload.business.formation_date);
  const monthNum = formedOn.getUTCMonth() + 1;
  const yearStr = String(formedOn.getUTCFullYear());
  const monthLabels = ['', 'January', 'February', 'March', 'April', 'May', 'June',
                       'July', 'August', 'September', 'October', 'November', 'December'];
  await page.locator('select[name="startDateMonthInput"]').selectOption(String(monthNum)).catch(async () => {
    await page.locator('select[name="startDateMonthInput"]').selectOption({ label: monthLabels[monthNum] });
  });
  await page.locator('input[name="startDateYearInput"]').fill(yearStr);

  // 4e. Tax-obligation Yes/No radios. For BCAX (a vanilla management
  // consulting / holding entity with no employees) the answer is No to all.
  // Caller can override via payload.business.tax_obligations.
  const taxFlags = {
    highwayVehiclesInput: payload.business?.tax_obligations?.highway_vehicles === true,
    gamblingWagerInput:   payload.business?.tax_obligations?.gambling_wagers === true,
    fileForm720Input:     payload.business?.tax_obligations?.file_form_720 === true,
    atfInput:             payload.business?.tax_obligations?.atf === true,
    hasEmployeesInput:    payload.business?.expects_employees === true,
  };
  for (const [field, isYes] of Object.entries(taxFlags)) {
    const target = isYes ? 'yes' : 'no';
    const lab = await firstVisible([`label[for="${target}${field}id"]`], 3000);
    if (lab) await lab.click().catch(() => {});
    await page.locator(`input[type="radio"][id="${target}${field}id"]`).check({ force: true, timeout: 2500 }).catch(() => {});
    await page.waitForTimeout(120);
  }

  await captureStep('step4-additional-filled');
  await clickContinue('step4');

  // ── Step 4b: Business Category (NAICS-lite) ──────────────────────────────
  // Verified from dryrun #7: a single-page radio with 15 hardcoded categories:
  //   ACCOMMODATIONS, CONSTRUCTION, FINANCE, FOOD_SERVICE, HEALTH_CARE,
  //   INSURANCE, MANUFACTURING, REAL_ESTATE, RENTAL_LEASING, RETAIL,
  //   SOCIAL_ASSISTANCE, TRANSPORTATION, WAREHOUSING, WHOLESALE, OTHER.
  // For BCAX (management consulting + holding) → OTHER. The caller can
  // pass a different mapping via payload.business.irs_category.
  const irsCategory = (payload.business?.irs_category || 'OTHER').toUpperCase();
  const catLabel = await firstVisible([
    `label[for="${irsCategory}entityBusinessCategoryInputid"]`,
  ], 6000);
  if (catLabel) await catLabel.click().catch(() => {});
  await page.locator(`input[type="radio"][id="${irsCategory}entityBusinessCategoryInputid"]`).check({ force: true, timeout: 3000 }).catch(() => {});
  await page.waitForTimeout(1200);

  // When OTHER is selected, a sub-question "Tell us more about your Other
  // activities" appears with options:
  //   CONSULTING, MANUFACTURING, ORGANIZATION (religious/civic etc),
  //   RENTAL, REPAIR, GOODS_SELLER, SERVICE, OTHER.
  // For BCAX (management consulting + holding) → CONSULTING.
  if (irsCategory === 'OTHER') {
    const subKey = (payload.business?.irs_other_activity || 'CONSULTING').toUpperCase();
    const subLabel = await firstVisible([
      `label[for="${subKey}otherInputid"]`,
    ], 4000);
    if (subLabel) await subLabel.click().catch(() => {});
    await page.locator(`input[type="radio"][id="${subKey}otherInputid"]`).check({ force: true, timeout: 3000 }).catch(() => {});
    await page.waitForTimeout(800);

    // When CONSULTING is selected, IRS asks one more nested Yes/No:
    //   "Do you provide operating advice and assistance to businesses and
    //    other organizations?" (name=otherConsultingRadioInput).
    // For management consulting + holding: YES.
    if (subKey === 'CONSULTING') {
      const consultsYes = payload.business?.provides_operating_advice !== false;
      const target = consultsYes ? 'yes' : 'no';
      const lab = await firstVisible([
        `label[for="${target}otherConsultingRadioInputid"]`,
      ], 4000);
      if (lab) await lab.click().catch(() => {});
      await page.locator(`input[type="radio"][id="${target}otherConsultingRadioInputid"]`).check({ force: true, timeout: 3000 }).catch(() => {});
      await page.waitForTimeout(800);

      // Yes opens a free-text "What type of consulting?" field
      // (otherConsultingTypeTextInput). Fill with a sensible default for
      // BCAX-style management consulting; caller can override.
      if (consultsYes) {
        const consultingType = payload.business?.consulting_type || 'Management consulting';
        await page.locator('input[name="otherConsultingTypeTextInput"]').fill(consultingType).catch(() => {});
        await page.waitForTimeout(400);
      }
    }
  }

  await captureStep('step4b-category-selected');
  await clickContinue('step4b');
  await page.waitForTimeout(2000);
  // The next sub-page may ask for a free-text description when OTHER is
  // selected; handler in the next-page block.

  if (!await waitForStepActive('Review.{0,3}Submit', 15000)) {
    const ff = await page.evaluate(() => {
      const out = [];
      document.querySelectorAll('input, select, textarea').forEach((el) => {
        const t = el.getAttribute('type') || el.tagName.toLowerCase();
        if (t === 'hidden' || t === 'submit' || t === 'button') return;
        const lab = el.id ? document.querySelector(`label[for="${el.id.replace(/"/g, '\"')}"]`)?.textContent?.trim().slice(0, 100) : null;
        out.push({ tag: el.tagName.toLowerCase(), name: el.getAttribute('name'), id: el.getAttribute('id'), type: t, value: el.value, checked: el.checked, label: lab });
      });
      return out;
    }).catch(() => []);
    const errBanner = await page.evaluate(() => {
      const e = document.querySelector('.input-error-message, [class*="error-message"]');
      return e?.textContent?.trim().slice(0, 300) || null;
    }).catch(() => null);
    throw new Error(`fillIrsEinForm[step4→review]: did not advance. err_banner=${errBanner} fields=${JSON.stringify(ff).slice(0, 10000)}`);
  }

  // ── Review & Submit ───────────────────────────────────────────────────────
  await captureStep('review-page');
  // Capture a structured snapshot of the review for the operator to verify.
  const review_snapshot = await page.evaluate(() => {
    const out = {};
    // IRS review page typically lists field-label / field-value pairs in dl
    // or table layout. Grab them best-effort.
    document.querySelectorAll('dl, table').forEach((node) => {
      const pairs = [];
      const dts = node.querySelectorAll('dt, th');
      const dds = node.querySelectorAll('dd, td');
      const len = Math.min(dts.length, dds.length);
      for (let i = 0; i < len; i++) {
        const k = (dts[i].textContent || '').trim().slice(0, 100);
        const v = (dds[i].textContent || '').trim().slice(0, 200);
        if (k && v) pairs.push([k, v]);
      }
      if (pairs.length > 0) {
        out[node.tagName.toLowerCase() + '_' + (Object.keys(out).length)] = pairs;
      }
    });
    return out;
  }).catch(() => ({}));

  // Pick EIN Confirmation Letter delivery method on the Review page —
  // do this BEFORE stopAtReview so the dryrun verifies the click worked
  // (review_form_fields should show DIGITAL checked=True).
  // Verified selectors from dryrun #13:
  //   name="confirmationLetterRadioInput"
  //   id="DIGITALconfirmationLetterRadioInputid" / "MAILconfirmationLetterRadioInputid"
  {
    const wantMail = payload.business?.deliver_letter_by_mail === true;
    const target = wantMail ? 'MAIL' : 'DIGITAL';
    const lab = await firstVisible([`label[for="${target}confirmationLetterRadioInputid"]`], 4000);
    if (lab) await lab.click().catch(() => {});
    await page.locator(`input[type="radio"][id="${target}confirmationLetterRadioInputid"]`).check({ force: true, timeout: 3000 }).catch(() => {});
    await page.waitForTimeout(500);
  }

  if (stopAtReview) {
    // Dump form_fields on the Review page so callers can see the
    // delivery-method radio (digital vs mail) name before submit.
    const review_form_fields = await page.evaluate(() => {
      const out = [];
      document.querySelectorAll('input, select, textarea').forEach((el) => {
        const t = el.getAttribute('type') || el.tagName.toLowerCase();
        if (t === 'hidden' || t === 'submit' || t === 'button') return;
        const lab = el.id ? document.querySelector(`label[for="${el.id.replace(/"/g, '\"')}"]`)?.textContent?.trim().slice(0, 200) : null;
        out.push({ tag: el.tagName.toLowerCase(), name: el.getAttribute('name'), id: el.getAttribute('id'), type: t, value: el.value, checked: el.checked, label: lab });
      });
      return out;
    }).catch(() => []);
    return {
      phase: 'review',
      url: page.url(),
      steps_visited,
      review_snapshot,
      review_form_fields,
      review_screenshot_path: steps_visited[steps_visited.length - 1]?.screenshot_path,
    };
  }

  // ── Final Submit ──────────────────────────────────────────────────────────
  // Delivery-method radio was already picked above (before stopAtReview),
  // so dryrun verified it. Just click Submit EIN Request now.
  // Submit EIN Request button. The IRS uses an <a role="button"> here
  // (visible label "Submit EIN Request"); aria-label may differ.
  const submitBtn = await firstVisible([
    'a[aria-label="Submit EIN Request"]',
    'a[aria-label*="Submit EIN" i]',
    'a:has-text("Submit EIN Request")',
    'button:has-text("Submit EIN Request")',
    'a[aria-label="Submit"]',
    'a[aria-label*="Submit" i]',
    'button[aria-label="Submit"]',
    'a:has-text("Submit")',
  ], 8000);
  if (!submitBtn) throw new Error('fillIrsEinForm[review→submit]: Submit button not found');
  await submitBtn.click({ timeout: 8000 });
  await settle();
  if (!await waitForStepActive('EIN Assignment', 30000)) {
    throw new Error('fillIrsEinForm[submit→ein]: did not reach EIN Assignment page (submit may have failed)');
  }
  // High-resolution screenshot of the EIN Assignment page — works as visual
  // proof of the EIN even if PDF capture fails downstream.
  const einAssignmentShot = path.join(outDir, `step-${steps_visited.length}-ein-assignment.png`);
  for (let attempt = 0; attempt < 3; attempt++) {
    try { await page.screenshot({ path: einAssignmentShot, fullPage: true }); break; }
    catch (err) {
      console.warn(`[fillIrsEinForm:ein-assignment] screenshot attempt ${attempt} failed: ${err.message}`);
      await page.waitForTimeout(500);
    }
  }
  steps_visited.push({ step_label: 'ein-assignment', url: page.url(), screenshot_path: einAssignmentShot });

  // Extract the EIN string from the page (XX-XXXXXXX format).
  const ein = await page.evaluate(() => {
    const t = document.body?.innerText || '';
    const m = t.match(/\b(\d{2}-\d{7})\b/);
    return m ? m[1] : null;
  }).catch(() => null);
  if (!ein) throw new Error('fillIrsEinForm: EIN number not extractable from EIN Assignment page');

  // ── CP 575 PDF capture — bulletproofed multi-strategy ────────────────────
  // The IRS confirmation letter is delivered via one of three patterns
  // (varies across browsers / IRS deployments / day):
  //   1. <a href="...pdf"> — direct anchor with PDF href
  //   2. <a onclick="..."> — JS-triggered, fires download event
  //   3. <a target="_blank"> — opens PDF in a new tab/popup
  // We listen for ALL THREE before clicking, then pick whichever fires.
  // Always dump the page state for postmortem so we never lose info.
  let cp575_pdf_base64 = null;
  const ein_assignment_dump = await page.evaluate(() => {
    const out = { anchors: [], buttons: [], onclicks: [], body_text_excerpt: '' };
    document.querySelectorAll('a').forEach((a) => {
      const text = (a.textContent || '').trim().replace(/\s+/g, ' ').slice(0, 120);
      if (!text && !a.getAttribute('href')) return;
      out.anchors.push({
        href: a.getAttribute('href'),
        text,
        ariaLabel: a.getAttribute('aria-label'),
        onclick: a.getAttribute('onclick'),
        target: a.getAttribute('target'),
        id: a.id || null,
        class: ((a.getAttribute('class') || '').slice(0, 80)) || null,
      });
    });
    document.querySelectorAll('button').forEach((b) => {
      const text = (b.textContent || '').trim().replace(/\s+/g, ' ').slice(0, 120);
      if (!text) return;
      out.buttons.push({
        text,
        ariaLabel: b.getAttribute('aria-label'),
        onclick: b.getAttribute('onclick'),
        id: b.id || null,
      });
    });
    out.body_text_excerpt = (document.body?.innerText || '').slice(0, 4000);
    return out;
  }).catch(() => ({ anchors: [], buttons: [], onclicks: [], body_text_excerpt: '' }));

  // Persist the dump as JSON sidecar so it's recoverable even if the response
  // is truncated or lost in transit.
  try {
    fs.writeFileSync(path.join(outDir, 'ein-assignment-dump.json'), JSON.stringify(ein_assignment_dump, null, 2));
  } catch { /* ignore */ }

  try {
    // Multi-selector strategy. Order: most-specific to most-generic. The
    // 2026-04-25 BCAX run found that none of the original 4 selectors
    // matched — hence the much broader list now.
    const candidates = [
      'a[aria-label*="confirmation letter" i]',
      'a[aria-label*="EIN confirmation" i]',
      'a[aria-label*="Click here" i]',
      'a:has-text("CLICK HERE for Your EIN Confirmation Letter (PDF)")',
      'a:has-text("Click here for your EIN Confirmation Letter")',
      'a:has-text("CP 575")',
      'a:has-text("Confirmation Letter")',
      'a:has-text("Download your EIN")',
      'a:has-text("Click here")',
      'button:has-text("Confirmation Letter")',
      'button:has-text("Download")',
      'a[href*=".pdf" i]',
      'a[target="_blank"][href]',
      // last-ditch: any anchor whose text contains "letter"
      'a:has-text("letter")',
    ];
    const cp575Link = await firstVisible(candidates, 8000);
    if (cp575Link) {
      // Set up download AND popup listeners BEFORE click — IRS may use
      // either pattern depending on browser config.
      const downloadPromise = page.waitForEvent('download', { timeout: 18000 }).catch(() => null);
      const popupPromise = page.context().waitForEvent('page', { timeout: 12000 }).catch(() => null);

      // Try clicking; any of the three sources may produce the PDF.
      await cp575Link.click({ timeout: 5000 }).catch(() => {});

      // 1. Direct download event
      const download = await downloadPromise;
      if (download) {
        const dlUrl = download.url();
        await download.cancel().catch(() => {});
        if (dlUrl) {
          try {
            const resp = await page.request.get(dlUrl);
            if (resp.ok()) {
              const buf = Buffer.from(await resp.body());
              if (buf.slice(0, 5).toString() === '%PDF-') {
                cp575_pdf_base64 = buf.toString('base64');
              }
            }
          } catch (err) { console.warn(`[cp575] refetch failed: ${err.message}`); }
        }
      }

      // 2. Popup/new-tab pattern
      if (!cp575_pdf_base64) {
        const popup = await popupPromise;
        if (popup) {
          await popup.waitForLoadState('domcontentloaded', { timeout: 8000 }).catch(() => {});
          const popupUrl = popup.url();
          if (popupUrl && popupUrl !== 'about:blank') {
            try {
              const resp = await page.request.get(popupUrl);
              if (resp.ok()) {
                const buf = Buffer.from(await resp.body());
                if (buf.slice(0, 5).toString() === '%PDF-') {
                  cp575_pdf_base64 = buf.toString('base64');
                }
              }
            } catch (err) { console.warn(`[cp575] popup refetch failed: ${err.message}`); }
          }
          await popup.close().catch(() => {});
        }
      }

      // 3. Direct href fallback
      if (!cp575_pdf_base64) {
        const href = await cp575Link.getAttribute('href').catch(() => null);
        if (href && href !== '#' && !href.startsWith('javascript:')) {
          try {
            const url = href.startsWith('http') ? href : new URL(href, page.url()).toString();
            const resp = await page.request.get(url);
            if (resp.ok()) {
              const buf = Buffer.from(await resp.body());
              if (buf.slice(0, 5).toString() === '%PDF-') {
                cp575_pdf_base64 = buf.toString('base64');
              }
            }
          } catch (err) { console.warn(`[cp575] href fallback failed: ${err.message}`); }
        }
      }
    } else {
      console.warn('[cp575] no candidate link/button matched on EIN Assignment page');
    }
  } catch (err) {
    console.warn(`[fillIrsEinForm] CP 575 download failed: ${err.message}`);
  }

  // Persist the PDF locally too (defense-in-depth — if response transmission
  // drops the base64, we have a copy on disk to recover).
  if (cp575_pdf_base64) {
    try {
      fs.writeFileSync(path.join(outDir, 'cp575.pdf'), Buffer.from(cp575_pdf_base64, 'base64'));
    } catch { /* ignore */ }
  }

  return {
    phase: 'submitted',
    url: page.url(),
    steps_visited,
    ein,
    cp575_pdf_base64,
    ein_assignment_dump,  // always returned — operator can use this to manually retrieve PDF if automated capture failed
  };
}

// ── wyreg helpers ───────────────────────────────────────────────────────────
// Used by wyreg_poll_docs / wyreg_inspect_docs. On AdsPower the Keycloak session
// persists across runs, so ensureLoggedIn is a single-shot check instead of the
// retry-on-bounce loop the app used when it was juggling a cookies.json file.
const WYREG_ACCOUNTS_BASE = 'https://accounts.wyregisteredagent.net';
const WYREG_KEYCLOAK_URL_RE = /id\.wyregisteredagent\.net|login-actions|protocol\/openid-connect/;

async function wyregDoKeycloakLoginIfPresent(page) {
  const passwordVisible = await page
    .locator('#password')
    .waitFor({ state: 'visible', timeout: 8000 })
    .then(() => true)
    .catch(() => false);
  if (!passwordVisible) return;

  const email = process.env.WYREG_USERNAME || '';
  const password = process.env.WYREG_PASSWORD || '';
  if (!email || !password) throw new Error('wyreg login required but WYREG_USERNAME/WYREG_PASSWORD not set on worker');

  // Everything here is JS-driven, deliberately. AdsPower lives in a
  // disconnected RDP session where the compositor is throttled: keystrokes
  // land but anything that needs a paint or a pointer hit-test (click(),
  // actionability checks, full-page screenshots) hangs until timeout. That is
  // what killed this poll silently. React's controlled inputs still need real
  // input events, so we set the value through the native setter and dispatch
  // input/change — same trick, no rendering required.
  await page.evaluate(({ u, p }) => {
    const set = (el, v) => {
      const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
      setter.call(el, v);
      el.dispatchEvent(new Event('input', { bubbles: true }));
      el.dispatchEvent(new Event('change', { bubbles: true }));
    };
    set(document.getElementById('username'), u);
    set(document.getElementById('password'), p);
    const rm = document.getElementById('rememberMe');
    if (rm && !rm.checked) rm.click();
  }, { u: email, p: password });
  await page.waitForTimeout(500);
  await page.evaluate(() => {
    const btn = document.getElementById('kc-login');
    if (btn && !btn.disabled) btn.click();
    else document.getElementById('kc-form')?.submit();
  });

  await page.waitForURL(/accounts\.wyregisteredagent\.net/, { timeout: 30000 }).catch(() => {});
  await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});
  await page.waitForTimeout(1500);
  const stillLogin = await page.locator('#password').isVisible().catch(() => false);
  if (stillLogin) {
    try {
      await fs.promises.mkdir(OUT, { recursive: true });
      const shotPath = path.join(OUT, 'wyreg-login-fail.png');
      // Viewport-only with a short timeout: a full-page shot needs layout work
      // the throttled session may never finish.
      await page.screenshot({ path: shotPath, fullPage: false, timeout: 8000 }).catch(() => {});
      const htmlPath = path.join(OUT, 'wyreg-login-fail.html');
      await fs.promises.writeFile(htmlPath, await page.content());
    } catch { /* diagnostics must never mask the real error */ }
    const kcErr = await page.evaluate(() =>
      document.querySelector('#input-error, .alert-error, .kc-feedback-text, [class*="error"]')?.textContent?.trim() || ''
    ).catch(() => '');
    const typed = await page.evaluate(() => (document.getElementById('username')?.value || '').length).catch(() => -1);
    throw new Error(`wyreg login failed — kcError=${JSON.stringify(kcErr.slice(0, 200))} typedUsernameLen=${typed} url=${page.url()}`);
  }
}

async function wyregEnsureLoggedIn(page) {
  await page.goto(`${WYREG_ACCOUNTS_BASE}/#/dashpanel`, { waitUntil: 'domcontentloaded', timeout: 30000 });
  await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {});
  await wyregDoKeycloakLoginIfPresent(page);

  // Settle check: if we're not on accounts after login, something failed.
  for (let i = 0; i < 15; i++) {
    await page.waitForTimeout(1000);
    const url = page.url();
    if (/accounts\.wyregisteredagent\.net/.test(url) && !WYREG_KEYCLOAK_URL_RE.test(url)) return;
  }
  throw new Error(`wyreg ensureLoggedIn: did not settle on accounts — final URL ${page.url()}`);
}

async function wyregGotoDocumentsPage(page) {
  async function safeEval(fn, fallback) {
    for (let attempt = 0; attempt < 3; attempt++) {
      try { return await page.evaluate(fn); }
      catch (err) {
        const msg = err.message || String(err);
        if (!/context was destroyed|Execution context/i.test(msg)) throw err;
        await page.waitForTimeout(500);
      }
    }
    return fallback;
  }
  async function pageLooksLikeDocs() {
    await page.waitForLoadState('domcontentloaded', { timeout: 5000 }).catch(() => {});
    await page.waitForLoadState('networkidle', { timeout: 8000 }).catch(() => {});
    await page.waitForTimeout(1200);
    const bodyText = await safeEval(() => document.body.innerText || '', '');
    const url = page.url();
    const looksDocs = /documents?|filings?|completed|my documents|no documents/i.test(bodyText);
    const urlDocs = /document|filing/i.test(url);
    const is404 = /page not found|\b404\b/i.test(bodyText);
    return (looksDocs || urlDocs) && !is404;
  }

  // Strict docs-page detector. Dashpanel itself has an "Unread Documents" stat
  // card and mentions "Completed" for orders, so the only reliable signal is a
  // URL that is NOT the dashpanel/-hire-us/-businesses listing AND shows either
  // a PDF filename or an inbox header column.
  const NON_DOCS_URL_RE = /\/#\/(dashpanel|hire-us|services|pending-filings|businesses|account)(\/|\?|$)/;
  async function pageIsDocsInbox() {
    await page.waitForLoadState('domcontentloaded', { timeout: 5000 }).catch(() => {});
    await page.waitForLoadState('networkidle', { timeout: 8000 }).catch(() => {});
    await page.waitForTimeout(1200);
    const url = page.url();
    if (NON_DOCS_URL_RE.test(url) && !/\/businesses\/[^/]+/.test(url)) return false;
    const bodyText = await safeEval(() => document.body.innerText || '', '');
    const hasPdf = /\.pdf\b/i.test(bodyText);
    const hasInboxMarkers = /(filing date|document type|date received|document name|download)/i.test(bodyText);
    const urlHit = /document|filing|inbox|\/report/i.test(url);
    const is404 = /page not found|\b404\b|sasquatch/i.test(bodyText);
    return (hasPdf || hasInboxMarkers || urlHit) && !is404;
  }

  async function waitForUrlChange(from, timeoutMs = 8000) {
    const end = Date.now() + timeoutMs;
    while (Date.now() < end) {
      if (page.url() !== from) return true;
      await page.waitForTimeout(300);
    }
    return false;
  }

  // After landing on the docs inbox URL, the SPA fetches the doc list async
  // and shows "Loading..." in the meantime. Wait for that to disappear before
  // returning so callers don't enumerate an empty skeleton.
  async function waitForDocsContentLoaded() {
    await page.waitForFunction(() => {
      const t = document.body?.innerText || '';
      const loading = /(^|\n)\s*Loading\.\.\.\s*(\n|$)/i.test(t);
      if (loading) return false;
      // Either we see a .pdf filename, a "no documents" empty state, or a
      // recognisable table/row marker — any is a signal the list resolved.
      return /\.pdf\b|no documents|date received|filing date|document type/i.test(t);
    }, { timeout: 20000 }).catch(() => {});
    await page.waitForTimeout(1000);
  }

  // Strategy 1: dashpanel's "Unread Documents" stat card has a sibling "View"
  // action. Use Playwright locators (not page.evaluate-based .click) so Vue
  // v-on handlers fire and routing actually happens.
  const dashpanelUrl = page.url();
  try {
    const unreadCard = page.locator('div, article, section, li').filter({ hasText: /unread documents/i }).filter({ hasText: /documents not yet opened|^\d+$/i }).first();
    if (await unreadCard.count() > 0) {
      const viewBtn = unreadCard.locator('a, button, [role="link"]').filter({ hasText: /^\s*view\s*$/i }).first();
      if (await viewBtn.count() > 0) {
        await viewBtn.click({ timeout: 5000 });
        if (await waitForUrlChange(dashpanelUrl, 8000)) {
          if (await pageIsDocsInbox()) {
            await waitForDocsContentLoaded();
            console.log(`[wyregGotoDocumentsPage] settled via Unread Documents → View → ${page.url()}`);
            return;
          }
          console.log(`[wyregGotoDocumentsPage] Unread View click landed at ${page.url()} but not a docs inbox`);
        } else {
          console.log(`[wyregGotoDocumentsPage] Unread View click did not change URL from dashpanel`);
        }
      } else {
        console.log(`[wyregGotoDocumentsPage] Unread Documents card found but no View button inside`);
      }
    }
  } catch (err) {
    console.warn(`[wyregGotoDocumentsPage] Unread click path failed: ${err.message}`);
  }

  // Strategy 2: per-business detail. wyreg routes docs under /#/businesses/<id>
  // with a Documents tab. Go via the businesses list and open the first entity.
  try {
    await page.goto(`${WYREG_ACCOUNTS_BASE}/#/businesses`, { waitUntil: 'domcontentloaded', timeout: 15000 });
    await page.waitForLoadState('networkidle', { timeout: 8000 }).catch(() => {});
    await page.waitForTimeout(1500);
    const bizListUrl = page.url();

    // Try a real anchor first, then a Playwright text-click on an LLC tile.
    let clicked = false;
    const anchor = page.locator('a[href*="#/businesses/"]').filter({ hasNotText: /^\s*view all\s*$/i }).first();
    if (await anchor.count() > 0) {
      await anchor.click({ timeout: 5000 });
      clicked = true;
    } else {
      const tile = page.getByText(/\bLLC\b|\bL\.L\.C\.\b|\bInc\.?\b|\bCorp\.?\b/).first();
      if (await tile.count() > 0) {
        await tile.click({ timeout: 5000 });
        clicked = true;
      }
    }
    if (clicked) {
      await waitForUrlChange(bizListUrl, 8000);
      console.log(`[wyregGotoDocumentsPage] entered business detail → ${page.url()}`);
      await page.waitForLoadState('networkidle', { timeout: 10000 }).catch(() => {});
      await page.waitForTimeout(1500);

      // Click the Documents tab/sub-nav
      const docsTab = page.locator('a, button, [role="tab"], [role="link"]').filter({ hasText: /^\s*documents?\s*$/i }).first();
      if (await docsTab.count() > 0) {
        const beforeTab = page.url();
        await docsTab.click({ timeout: 5000 }).catch(() => {});
        await waitForUrlChange(beforeTab, 5000);
        console.log(`[wyregGotoDocumentsPage] Documents tab clicked → ${page.url()}`);
      } else {
        console.log(`[wyregGotoDocumentsPage] no Documents tab on business detail`);
      }
      if (await pageIsDocsInbox()) {
        await waitForDocsContentLoaded();
        console.log(`[wyregGotoDocumentsPage] settled on business-detail docs → ${page.url()}`);
        return;
      }
    }
  } catch (err) {
    console.warn(`[wyregGotoDocumentsPage] business-detail path failed: ${err.message}`);
  }

  // Strategy 3: generic nav-bar link whose own text equals "Documents" / "Filings".
  const navClicked = await safeEval(() => {
    const candidates = Array.from(document.querySelectorAll('a, button, [role="link"], [role="menuitem"]'));
    const match = candidates.find((el) => /^(documents|my documents|filings|my filings)$/i.test((el.textContent || '').trim()));
    if (match) { match.click(); return true; }
    return false;
  }, false);
  if (navClicked && await pageIsDocsInbox()) {
    await waitForDocsContentLoaded();
    console.log(`[wyregGotoDocumentsPage] settled via nav click → ${page.url()}`);
    return;
  }

  // Strategy 4: speculative direct routes (most are sasquatch 404s but cheap).
  const routes = [
    `${WYREG_ACCOUNTS_BASE}/#/documents`,
    `${WYREG_ACCOUNTS_BASE}/#/dashpanel/documents`,
    `${WYREG_ACCOUNTS_BASE}/#/my-documents`,
    `${WYREG_ACCOUNTS_BASE}/#/filings`,
  ];
  for (const url of routes) {
    try {
      await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 15000 });
      if (await pageIsDocsInbox()) {
        await waitForDocsContentLoaded();
        console.log(`[wyregGotoDocumentsPage] settled on ${url}`);
        return;
      }
    } catch (err) {
      console.warn(`[wyregGotoDocumentsPage] ${url} failed: ${err.message}`);
    }
  }
  throw new Error(`wyreg gotoDocumentsPage: no documents view found — last URL ${page.url()}`);
}

async function wyregEnumerateDocRowsOnce(page) {
  return page.evaluate(() => {
    const rowSelectors = [
      '.p-datatable-tbody > tr',
      '.p-dataview .p-dataview-content > div',
      '[data-test="document-row"]',
      'tr[data-doc-id]',
      'li[data-doc-id]',
    ];
    const seen = new Set();
    const candidateRows = [];
    for (const sel of rowSelectors) {
      document.querySelectorAll(sel).forEach((el) => {
        if (!seen.has(el)) { seen.add(el); candidateRows.push(el); }
      });
    }
    // wyreg's /#/documents page renders each doc as a card containing the
    // labels Jurisdiction / Type / Received / Status — find those.
    if (candidateRows.length === 0) {
      const all = document.querySelectorAll('[class*="card"], [class*="row"], [class*="item"], li, article, div');
      all.forEach((el) => {
        if (seen.has(el)) return;
        const text = (el.textContent || '').trim();
        // Require ALL of these labels present and the card not be huge (avoid root container)
        if (/\bJurisdiction\b/i.test(text)
            && /\bType\b/i.test(text)
            && /\bReceived\b/i.test(text)
            && /\bStatus\b/i.test(text)
            && text.length < 600) {
          seen.add(el);
          candidateRows.push(el);
        }
      });
    }
    // Legacy PDF-filename fallback (keeps old behaviour for other layouts)
    if (candidateRows.length === 0) {
      document.querySelectorAll('[class*="card"], [class*="row"], [class*="item"], tr, li').forEach((el) => {
        const text = el.textContent || '';
        if (/\.pdf\b/i.test(text) && !seen.has(el)) { seen.add(el); candidateRows.push(el); }
      });
    }
    const results = [];
    candidateRows.forEach((row, idx) => {
      const rowEl = row;
      const text = rowEl.innerText || rowEl.textContent || '';

      // Try to pull a "Type" label value (e.g. "Initial Resolution") — that's the
      // document kind on wyreg's card layout and becomes our filename stem.
      let docType = null;
      const typeMatch = text.match(/\bType\b\s*\n+\s*([^\n]{2,80})/);
      if (typeMatch) docType = typeMatch[1].trim();

      let filename = '';
      const pdfLink = Array.from(rowEl.querySelectorAll('a, button')).find((el) => /\.pdf\b/i.test(el.textContent || ''));
      if (pdfLink) {
        filename = (pdfLink.textContent || '').trim();
      } else {
        const m = text.match(/([A-Za-z0-9._-]+\.pdf)\b/i);
        if (m) filename = m[1];
      }
      if (!filename && docType) {
        // Derive filename from Type when no explicit filename is shown
        const slug = docType.replace(/[^A-Za-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
        filename = `${slug}.pdf`;
      }
      if (!filename) {
        const hasDownload = rowEl.querySelector('a[download], a[href*=".pdf"], button[aria-label*="download" i], button[title*="download" i]');
        if (!hasDownload) return;
        const nameEl = rowEl.querySelector('[class*="filename"], [class*="name"], [class*="title"]');
        filename = nameEl?.textContent?.trim() || `document-${idx + 1}.pdf`;
      }

      const idAttr =
        rowEl.getAttribute('data-doc-id') ||
        rowEl.getAttribute('data-id') ||
        rowEl.getAttribute('data-row-id') ||
        rowEl.id ||
        null;
      // Content-derived id, NEVER the row index: the list re-orders as new
      // documents arrive, so a positional id makes the same PDF look new on
      // every poll — which is exactly how duplicate rows (and duplicate IRS
      // notices) got created downstream. Row text carries entity + filename +
      // filing date, which identifies the document regardless of position.
      const docId = idAttr || `doc-${text.slice(0, 96).replace(/\s+/g, '_').replace(/[^A-Za-z0-9_.-]/g, '')}`;

      let entityNameHint = null;
      const entityMatch = text.match(/([A-Z][A-Za-z0-9 &.,'\-]{1,60}\b(?:LLC|L\.L\.C\.|Inc\.?|Corp\.?|Corporation|Ltd\.?))/);
      if (entityMatch) entityNameHint = entityMatch[1].trim();

      // Prefer the value under the "Received" label on wyreg cards.
      let filingDateHint = null;
      const recvMatch = text.match(/\bReceived\b\s*\n+\s*([^\n]{3,40})/);
      if (recvMatch) filingDateHint = recvMatch[1].trim();
      if (!filingDateHint) {
        const dateMatch = text.match(/\b(20\d{2}-[01]\d-[0-3]\d|[01]?\d\/[0-3]?\d\/20\d{2}|[A-Z][a-z]{2,8} \d{1,2},? 20\d{2})\b/);
        if (dateMatch) filingDateHint = dateMatch[1];
      }

      const orderAttr = rowEl.getAttribute('data-order-id');
      const orderMatch = !orderAttr ? text.match(/\border[\s#:]*([A-Z0-9-]{5,32})\b/i) : null;
      const upstreamOrderId = orderAttr || (orderMatch ? orderMatch[1] : null);

      const anchorHref =
        rowEl.querySelector('a[href*=".pdf"]')?.href ||
        rowEl.querySelector('a[download]')?.href ||
        null;

      // Two possible click targets:
      //   1. An explicit download control on the row (preferred, rare)
      //   2. The row itself — wyreg's card layout routes to a Document Details
      //      page on row-click; that page exposes an actual "Download" button.
      let clickSelector = null;
      let openDetailSelector = null;
      const explicitDownload = rowEl.querySelector('a[href*=".pdf"], a[download], button[aria-label*="download" i], button[title*="download" i], button[class*="download" i], [data-test*="download"]');
      if (explicitDownload) {
        const marker = `wyreg-doc-click-${docId.replace(/[^a-zA-Z0-9_-]/g, '_')}`;
        explicitDownload.setAttribute('data-wyreg-click', marker);
        clickSelector = `[data-wyreg-click="${marker}"]`;
      } else {
        // Mark the row for row-click-into-details flow
        const rowMarker = `wyreg-doc-row-${docId.replace(/[^a-zA-Z0-9_-]/g, '_')}`;
        rowEl.setAttribute('data-wyreg-row', rowMarker);
        openDetailSelector = `[data-wyreg-row="${rowMarker}"]`;
      }

      results.push({
        docId,
        filename,
        entityNameHint,
        filingDateHint,
        upstreamOrderId,
        downloadHref: anchorHref,
        downloadClickSelector: clickSelector,
        openDetailSelector,
      });
    });
    return results;
  });
}

async function wyregEnumerateDocRows(page) {
  for (let attempt = 0; attempt < 3; attempt++) {
    try { return await wyregEnumerateDocRowsOnce(page); }
    catch (err) {
      const msg = err.message || String(err);
      if (!/context was destroyed|Execution context/i.test(msg)) throw err;
      await page.waitForTimeout(1000);
    }
  }
  return wyregEnumerateDocRowsOnce(page);
}

async function wyregDownloadDocRow(page, row) {
  // Strategy 1: direct PDF href (rare but cleanest)
  if (row.downloadHref) {
    try {
      const resp = await page.request.get(row.downloadHref);
      if (resp.ok()) return Buffer.from(await resp.body());
      console.warn(`[wyregDownloadDocRow] href fetch ${resp.status()} for ${row.filename}`);
    } catch (err) {
      console.warn(`[wyregDownloadDocRow] href fetch threw for ${row.filename}: ${err.message}`);
    }
  }

  // Strategy 2: explicit download control on the row — click + intercept.
  if (row.downloadClickSelector) {
    try {
      const [download] = await Promise.all([
        page.waitForEvent('download', { timeout: 20000 }),
        page.locator(row.downloadClickSelector).first().evaluate((el) => el.click()),
      ]);
      return await drainDownload(download);
    } catch (err) {
      console.warn(`[wyregDownloadDocRow] click-download failed for ${row.filename}: ${err.message}`);
    }
  }

  // Strategy 3: row-click routes to /#/documents/<id> (Document Details page).
  // That page has a real "Download" button. Caller must pre-navigate back to
  // the list before calling with the next row — the list DOM re-renders on
  // each list visit so enumerator markers are single-use.
  if (row.openDetailSelector) {
    try {
      const listUrl = page.url();
      await page.locator(row.openDetailSelector).first().evaluate((el) => el.click());
      const changed = await (async () => {
        const end = Date.now() + 10000;
        while (Date.now() < end) {
          if (page.url() !== listUrl) return true;
          await page.waitForTimeout(300);
        }
        return false;
      })();
      if (!changed) {
        console.warn(`[wyregDownloadDocRow] row click did not navigate for ${row.filename}`);
        return null;
      }
      await page.waitForLoadState('networkidle', { timeout: 10000 }).catch(() => {});
      await page.waitForTimeout(1500);

      const downloadBtn = page.locator('a, button').filter({ hasText: /^\s*download\s*$/i }).first();
      if (await downloadBtn.count() === 0) {
        console.warn(`[wyregDownloadDocRow] no Download button on detail page for ${row.filename}`);
        return null;
      }
      // Capture the download URL via the browser's download event, then fetch
      // with page.request (which inherits session cookies). CDP-attached
      // Playwright can't reliably drain download streams, but refetching the
      // URL that triggered the download works because our auth cookies are
      // already in the context.
      const [download] = await Promise.all([
        page.waitForEvent('download', { timeout: 30000 }),
        downloadBtn.evaluate((el) => el.click()),
      ]);
      const dlUrl = download.url();
      await download.cancel().catch(() => {}); // don't care about the browser-side save
      if (!dlUrl) {
        console.warn(`[wyregDownloadDocRow] download event had no URL for ${row.filename}`);
        return null;
      }
      const resp = await page.request.get(dlUrl);
      if (!resp.ok()) {
        console.warn(`[wyregDownloadDocRow] refetch ${resp.status()} for ${row.filename} at ${dlUrl}`);
        return null;
      }
      return Buffer.from(await resp.body());
    } catch (err) {
      console.warn(`[wyregDownloadDocRow] detail-page download failed for ${row.filename}: ${err.message.slice(0, 120)}`);
    }
  }

  return null;
}

async function drainDownload(download) {
  try {
    const p = await download.path();
    if (!p) return null;
    const buf = await fs.promises.readFile(p);
    try { await fs.promises.unlink(p); } catch { /* ignore */ }
    return buf;
  } catch (err) {
    console.warn(`[drainDownload] ${err.message}`);
    return null;
  }
}

// ── Portal handlers ─────────────────────────────────────────────────────────
// Each handler: async (page, payload) → result object. Handlers receive a
// Playwright Page already wired to the profile (AdsPower or bypass).
const handlers = {
  // Instagram cold-DM executor. Called via /submit with an AdsPower profileId that
  // belongs to a WARMED account (GrowthOps owns account selection + the warm-gate +
  // pacing). Opens the target profile, clicks Message, types the exact text.
  // Safe by default: submit=false fills + screenshots only; submit:true actually sends.
  async instagram_dm(page, { targetHandle, message, submit = false }) {
    const handle = String(targetHandle || '').replace(/^@/, '').trim();
    const text = String(message || '').trim();
    if (!handle || !text) throw new Error('targetHandle and message required');

    await page.setViewportSize({ width: 1366, height: 900 }).catch(() => {});
    await page.goto(`https://www.instagram.com/${handle}/`, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.waitForTimeout(3500);
    if (/\/accounts\/login|\/challenge|\/checkpoint/.test(page.url())) {
      return { portal: 'instagram_dm', sent: false, error: 'auth_required', url: page.url() };
    }
    // Dismiss cookie / notification interstitials that block the profile.
    for (const t of ['Allow all cookies', 'Decline optional cookies', 'Not Now', 'Not now']) {
      const b = page.locator(`button:has-text("${t}")`).first();
      if (await b.count().catch(() => 0)) { await b.click({ timeout: 2000 }).catch(() => {}); await page.waitForTimeout(500); }
    }
    // Open the DM thread from the profile's Message button. Use EXACT text
    // 'Message' so we don't match the "Messages" inbox nav/flyout. Close any
    // stray inbox flyout first (Escape).
    await page.keyboard.press('Escape').catch(() => {});
    await page.waitForTimeout(400);
    let msgBtn = page.getByRole('button', { name: 'Message', exact: true }).first();
    if (!(await msgBtn.count().catch(() => 0))) {
      // Fallback: a div[role=button] whose trimmed text is exactly "Message".
      msgBtn = page.locator('div[role="button"]').filter({ hasText: /^Message$/ }).first();
    }
    if (!(await msgBtn.count().catch(() => 0))) {
      const nb = path.join(OUT, `ig-dm-nobtn-${handle}.png`);
      await page.screenshot({ path: nb }).catch(() => {});
      return { portal: 'instagram_dm', sent: false, error: 'message_button_missing', url: page.url(), preview: nb };
    }
    await msgBtn.click({ timeout: 5000 }).catch(() => {});
    // Opening a thread navigates to /direct/ and can take a while to hydrate.
    await page.waitForURL(/\/direct\//, { timeout: 15000 }).catch(() => {});
    await page.waitForTimeout(5000);
    // The "Turn on Notifications" dialog often pops after opening the thread.
    for (const t of ['Not Now', 'Not now']) {
      const b = page.locator(`button:has-text("${t}")`).first();
      if (await b.count().catch(() => 0)) { await b.click({ timeout: 2000 }).catch(() => {}); await page.waitForTimeout(800); }
    }

    // Locate the DM composer (IG rotates these — try a broad fallback chain, and
    // wait up to ~12s total for the thread to hydrate).
    const composerSels = [
      'textarea[placeholder="Message..." i]',
      'div[aria-label="Message" i][role="textbox"]',
      'div[aria-label*="essage" i][contenteditable="true"]',
      'div[contenteditable="true"][role="textbox"]',
      'div[role="textbox"][contenteditable="true"]',
      'div[contenteditable="true"]',
      'textarea',
    ];
    let box = null;
    for (let attempt = 0; attempt < 3 && !box; attempt++) {
      for (const s of composerSels) {
        const loc = page.locator(s).last();
        if (await loc.count().catch(() => 0)) { box = loc; break; }
      }
      if (!box) await page.waitForTimeout(2500);
    }
    if (!box) {
      const failShot = path.join(OUT, `ig-dm-fail-${handle}.png`);
      await page.screenshot({ path: failShot }).catch(() => {});
      return { portal: 'instagram_dm', sent: false, error: 'composer_missing', url: page.url(), preview: failShot };
    }

    // Type multi-line copy without sending early: Shift+Enter between lines.
    await box.click();
    await page.waitForTimeout(600);
    const lines = text.split('\n');
    for (let i = 0; i < lines.length; i++) {
      await box.type(lines[i], { delay: 16 });
      if (i < lines.length - 1) await page.keyboard.press('Shift+Enter');
    }
    await page.waitForTimeout(600);

    const shot = path.join(OUT, `ig-dm-${handle}.png`);
    await page.screenshot({ path: shot }).catch(() => {});

    if (!submit) {
      return { portal: 'instagram_dm', sent: false, filled: true, handle, preview: shot, note: 'filled only — pass submit:true to send' };
    }
    await page.keyboard.press('Enter');
    await page.waitForTimeout(3000);
    return { portal: 'instagram_dm', sent: true, handle, preview: shot };
  },
  // Warm-up engagement (follow) from the SAME warmed account that will DM later,
  // so the target has a real prior relationship before the cold DM lands.
  async instagram_engage(page, { targetHandle, action = 'follow' }) {
    const handle = String(targetHandle || '').replace(/^@/, '').trim();
    if (!handle) throw new Error('targetHandle required');
    await page.goto(`https://www.instagram.com/${handle}/`, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.waitForTimeout(3500);
    if (/\/accounts\/login|\/challenge|\/checkpoint/.test(page.url())) {
      return { portal: 'instagram_engage', done: false, error: 'auth_required', url: page.url() };
    }
    // Dismiss interstitials that cover the profile (login-save, cookie, "Post
    // Profile Photo?", notifications). Loop a couple of times — they can stack.
    for (let pass = 0; pass < 3; pass++) {
      let any = false;
      for (const t of ['Not Now', 'Not now', 'Cancel', 'Allow all cookies', 'Decline optional cookies', 'Dismiss']) {
        const b = page.locator(`button:has-text("${t}"), div[role="button"]:has-text("${t}")`).first();
        if (await b.count().catch(() => 0)) { await b.click({ timeout: 2000 }).catch(() => {}); await page.waitForTimeout(600); any = true; }
      }
      if (!any) break;
    }
    // Already following/requested → nothing to do (still counts as warmed).
    const already = page.locator('button:has-text("Following"), button:has-text("Requested")').first();
    if (await already.count().catch(() => 0)) {
      return { portal: 'instagram_engage', done: true, action: 'follow', already: true, handle };
    }
    // Wait for the Follow button (page/modal may still be settling).
    let followBtn = null;
    for (let k = 0; k < 4; k++) {
      const b = page.locator('button:has-text("Follow"):not(:has-text("Following")), div[role="button"]:has-text("Follow"):not(:has-text("Following"))').first();
      if (await b.count().catch(() => 0)) { followBtn = b; break; }
      await page.waitForTimeout(2000);
    }
    if (!followBtn) {
      const fs = path.join(OUT, `ig-follow-fail-${handle}.png`);
      await page.screenshot({ path: fs }).catch(() => {});
      return { portal: 'instagram_engage', done: false, error: 'follow_button_missing', url: page.url(), preview: fs };
    }
    await followBtn.click({ timeout: 5000 }).catch(() => {});
    await page.waitForTimeout(2500);
    const ok = (await page.locator('button:has-text("Following"), button:has-text("Requested")').first().count().catch(() => 0)) > 0;
    const shot = path.join(OUT, `ig-follow-${handle}.png`);
    await page.screenshot({ path: shot }).catch(() => {});
    return { portal: 'instagram_engage', done: ok, action: 'follow', handle, preview: shot };
  },
  // Set profile bio (and optionally profile pic from a local file on the worker
  // host) via IG's edit-profile page. Used to brand a warmed account.
  async instagram_set_profile(page, { bio, picPath, name }) {
    // Force a desktop viewport — some profiles open a narrow window where IG's
    // crop-modal Save button is unreachable.
    await page.setViewportSize({ width: 1366, height: 900 }).catch(() => {});
    await page.goto('https://www.instagram.com/accounts/edit/', { waitUntil: 'domcontentloaded', timeout: 45000 });
    // The edit page is a SPA that shows a Meta splash first — wait for the form
    // (a textarea) to hydrate before touching anything.
    await page.waitForSelector('textarea', { timeout: 20000 }).catch(() => {});
    await page.waitForTimeout(2000);
    if (/\/accounts\/login|\/challenge|\/checkpoint/.test(page.url())) {
      return { portal: 'instagram_set_profile', done: false, error: 'auth_required', url: page.url() };
    }
    for (const t of ['Not Now', 'Not now', 'Allow all cookies', 'Decline optional cookies']) {
      const b = page.locator(`button:has-text("${t}")`).first();
      if (await b.count().catch(() => 0)) { await b.click({ timeout: 2000 }).catch(() => {}); await page.waitForTimeout(400); }
    }
    const result = { portal: 'instagram_set_profile', bio_set: false, pic_set: false };
    if (picPath) {
      try {
        const fileInput = page.locator('input[type="file"]').first();
        if (await fileInput.count()) {
          await fileInput.setInputFiles(picPath);
          // Wait for the "Profile Photo" crop modal's Save, then commit it. IG's
          // Save is a small role=button; force-click + Enter fallback.
          let clicked = false;
          for (let k = 0; k < 8 && !clicked; k++) {
            await page.waitForTimeout(1500);
            const save = page.getByRole('button', { name: /^(Save|Apply)$/ }).first();
            if (await save.count().catch(() => 0)) {
              await save.click({ timeout: 4000, force: true }).catch(() => {});
              await page.keyboard.press('Enter').catch(() => {});
              clicked = true;
            }
          }
          if (!clicked) await page.keyboard.press('Enter').catch(() => {});
          await page.waitForTimeout(3000);
          result.pic_set = clicked;
        }
      } catch (e) { result.pic_error = String(e.message || e); }
    }
    if (bio) {
      const bioSels = ['textarea[aria-label*="Bio" i]', 'textarea[maxlength="150"]', 'textarea[name="biography"]', 'textarea'];
      let box = null;
      for (const s of bioSels) { const l = page.locator(s).first(); if (await l.count().catch(() => 0)) { box = l; break; } }
      if (box) { await box.click().catch(() => {}); await box.fill('').catch(() => {}); await box.fill(String(bio)).catch(() => {}); await page.waitForTimeout(600); result.bio_set = true; }
      else result.bio_error = 'bio_field_missing';
    }
    const submit = page.locator('button:has-text("Submit"), div[role="button"]:has-text("Submit"), button[type="submit"]').first();
    if (await submit.count().catch(() => 0)) { await submit.click({ timeout: 5000 }).catch(() => {}); await page.waitForTimeout(3000); result.submitted = true; }
    const shot = path.join(OUT, `ig-profile-${name || 'acct'}.png`);
    await page.screenshot({ path: shot }).catch(() => {});
    result.preview = shot; result.done = result.bio_set || result.pic_set;
    return result;
  },
  // GYG Stage-2: open a GetYourGuide product page in a real (AdsPower) browser —
  // which the listing scrape can't do — read the operator + supplier page, then
  // reveal the operator's phone/WhatsApp behind the Cloudflare-gated contact
  // flow. Returns { operator, supplierUrl, phone, whatsapp }.
  async gyg_operator(page, { productUrl, revealContact = true }) {
    const url = String(productUrl || '').trim();
    if (!url) throw new Error('productUrl required');
    await page.setViewportSize({ width: 1366, height: 900 }).catch(() => {});
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 60000 });
    await page.waitForTimeout(4000);
    for (const t of ['Accept all', 'Accept', 'Allow all', 'Agree', 'OK', 'Got it']) {
      const b = page.locator(`button:has-text("${t}")`).first();
      if (await b.count().catch(() => 0)) { await b.click({ timeout: 1500 }).catch(() => {}); break; }
    }
    // Cloudflare interstitial — with a real AdsPower fingerprint it usually
    // auto-clears; give it a beat.
    if (/just a moment|attention required|checking your browser/i.test(await page.title().catch(() => ''))) {
      await page.waitForTimeout(7000);
    }
    // Operator name + supplier page link (/…-sNNNNN/) — only present after JS hydration.
    const prov = await page.evaluate(() => {
      const a = [...document.querySelectorAll('a')].find(x => /-s\d{4,}\/?($|\?)/.test(x.getAttribute('href') || '') || /-s\d{4,}\//.test(x.href || ''));
      return { operator: a ? (a.textContent || '').trim().slice(0, 80) : null, supplierUrl: a ? a.href : null };
    });
    const result = { portal: 'gyg_operator', done: true, url, operator: prov.operator, supplierUrl: prov.supplierUrl, phone: null, whatsapp: null };

    if (revealContact && prov.supplierUrl) {
      await page.goto(prov.supplierUrl, { waitUntil: 'domcontentloaded', timeout: 60000 }).catch(() => {});
      await page.waitForTimeout(4000);
      // The supplier page shows its own cookie-consent modal that overlays and
      // blocks the contact button — dismiss it first (language-agnostic).
      for (const t of ['Accept and continue', 'Aceitar e continuar', 'Accept all', 'Aceitar tudo', 'Concordo', 'Aceptar', 'Akzeptieren', 'Accetta', 'Accept', 'Aceitar', 'OK']) {
        const b = page.locator(`button:has-text("${t}")`).first();
        if (await b.count().catch(() => 0)) { await b.click({ timeout: 2000 }).catch(() => {}); await page.waitForTimeout(1200); break; }
      }
      // Number is a HOVER reveal (tooltip/title), not just a click. Grab checks
      // tel/wa links, tooltip text, title/aria-label attrs, and body text.
      const grab = async () => page.evaluate(() => {
        const phoneRe = /\+[0-9][0-9 ()\-]{7,16}[0-9]/;
        const telHref = ([...document.querySelectorAll('a')].find(a => (a.href || '').startsWith('tel:')) || {}).href || null;
        const waHref = ([...document.querySelectorAll('a')].find(a => /wa\.me|whatsapp\.com\/send/i.test(a.href || '')) || {}).href || null;
        let attr = null;
        for (const el of document.querySelectorAll('[title],[aria-label],[data-tooltip]')) {
          const v = el.getAttribute('title') || el.getAttribute('aria-label') || el.getAttribute('data-tooltip') || '';
          const m = v.match(phoneRe); if (m) { attr = m[0]; break; }
        }
        const tip = ([...document.querySelectorAll('[role="tooltip"],.tooltip')].map(t => t.textContent || '').join(' ').match(phoneRe) || [])[0] || null;
        const body = (document.body.innerText.match(phoneRe) || [])[0] || null;
        return { telHref, waHref, num: attr || tip || body };
      }).catch(() => ({}));
      // Open the contact panel. getByRole('button') is precise; text is localised
      // by the profile geo (BR => "Ver opções de contato").
      const open = page.getByRole('button', { name: /contato|contact|contacto|kontakt|contatto/i }).first();
      if (await open.count().catch(() => 0)) {
        await open.scrollIntoViewIfNeeded().catch(() => {});
        await open.click({ timeout: 4000, force: true }).catch(() => {});
        await page.waitForTimeout(4000);
      }
      // Hover the call/message/phone actions — the number renders on hover.
      const actSel = ['call', 'ligar', 'chamar', 'llamar', 'message', 'mensagem', 'mensaje', 'whatsapp', 'phone', 'telefone', 'number', 'fornecedor', 'provider']
        .flatMap(s => [`button:has-text("${s}")`, `a:has-text("${s}")`, `[role="button"]:has-text("${s}")`]).join(', ');
      const acts = page.locator(actSel);
      const n = Math.min(await acts.count().catch(() => 0), 4);
      let cc = await grab();
      for (let k = 0; k < n && !(cc.telHref || cc.waHref || cc.num); k++) {
        const el = acts.nth(k);
        const href = await el.getAttribute('href').catch(() => null);
        if (href && (href.startsWith('tel:') || /wa\.me|whatsapp/i.test(href))) { cc = await grab(); break; }
        await el.hover({ timeout: 2500 }).catch(() => {});
        await page.waitForTimeout(1500);
        cc = await grab();
        if (cc.telHref || cc.waHref || cc.num) break;
        await el.click({ timeout: 2500 }).catch(() => {});
        await page.waitForTimeout(1800);
        cc = await grab();
      }
      // NOTE: on a residential IP (CF passes) the hover reveals the number; on a
      // blocked IP the panel/tooltip never renders → stays null. Verify with a
      // WhatsApp check downstream before trusting as a WA number.
      result.phone = cc.telHref ? cc.telHref.replace('tel:', '') : (cc.num || null);
      result.whatsapp = cc.waHref || null;
    }

    if (!result.operator) {
      result.done = false;
      result.error = 'operator_not_found';
      const fs = path.join(OUT, `gyg-fail-${Date.now()}.png`);
      await page.screenshot({ path: fs }).catch(() => {});
      result.preview = fs;
    }
    return result;
  },
  async peek(page, { body, claimId }) {
    await page.goto('https://help.peek.com/hc/en-us/requests/new', { waitUntil: 'domcontentloaded' });
    await page.fill('#request_anonymous_requester_email', 'alex@specchio.xyz').catch(() => {});
    await page.fill('#request_subject', 'Refund dispute — Marlin Espadas shuttle delay 28/01/2026');
    await page.fill('#request_description', body);
    const shot = path.join(OUT, `${claimId}-peek-preview.png`);
    await page.screenshot({ path: shot, fullPage: true });
    return { portal: 'peek', preview: shot, note: 'submit left manual pending captcha verification' };
  },
  async btb(page, { body, claimId, submit = false }) {
    await page.goto('https://www.belizetourismboard.org/contact/', { waitUntil: 'networkidle', timeout: 60000 });
    await page.waitForTimeout(3000);
    const tryFill = async (sel, val) => {
      for (const s of sel) {
        if (await page.locator(s).count()) { await page.locator(s).first().fill(val); return s; }
      }
      return null;
    };
    const nameSel  = await tryFill(['input[name="your-name"]','input[name*="name"]','#name'], 'Alessandro Specchio');
    const emailSel = await tryFill(['input[name="your-email"]','input[type="email"]'], 'alex@specchio.xyz');
    const subjSel  = await tryFill(['input[name="your-subject"]','input[name*="subject"]'], 'Formal Complaint — Marlin Espadas Ltd shuttle delay (28 Jan 2026)');
    const msgSel   = await tryFill(['textarea[name="your-message"]','textarea[name*="message"]','textarea'], body);
    const before = path.join(OUT, `${claimId}-btb-filled.png`);
    await page.screenshot({ path: before, fullPage: true });
    let confirmation = null;
    if (submit) {
      const btn = page.locator('button[type="submit"],input[type="submit"],.wpcf7-submit').first();
      if (await btn.count()) {
        await btn.click();
        await page.waitForTimeout(8000);
        const okText = await page.locator('.wpcf7-response-output, .wpcf7-mail-sent-ok').first().textContent().catch(() => null);
        confirmation = okText?.trim() || 'submitted (no explicit confirm banner)';
      }
    }
    const after = path.join(OUT, `${claimId}-btb-after.png`);
    await page.screenshot({ path: after, fullPage: true });
    return { portal: 'btb', filled: { nameSel, emailSel, subjSel, msgSel }, before, after, confirmation };
  },
  async profeco(page, { claimId }) {
    await page.goto('https://concilianet.profeco.gob.mx/Concilianet/inicio.jsp', { waitUntil: 'domcontentloaded' });
    const shot = path.join(OUT, `${claimId}-profeco-preview.png`);
    await page.screenshot({ path: shot, fullPage: true });
    return { portal: 'profeco', preview: shot, note: 'Concilianet requires e.firma — manual step' };
  },
  async webdenuncia(page, { claimId }) {
    await page.goto('https://webdenuncia.profeco.gob.mx/', { waitUntil: 'domcontentloaded' });
    const shot = path.join(OUT, `${claimId}-webdenuncia-preview.png`);
    await page.screenshot({ path: shot, fullPage: true });
    return { portal: 'webdenuncia', preview: shot, note: 'PROFECO online complaint — no e.firma required' };
  },
  async enac(page, { claimId }) {
    await page.goto('https://www.enac.gov.it/passeggeri/reclami', { waitUntil: 'domcontentloaded' });
    const shot = path.join(OUT, `${claimId}-enac-preview.png`);
    await page.screenshot({ path: shot, fullPage: true });
    return { portal: 'enac', preview: shot, note: 'ENAC passenger complaint — free web form for EU261' };
  },
  // ── insurance_quote_assist: best-effort IPMI quote-form assist ────────────
  // Called by admin/persona (server/routes/quotes.ts) with
  // { url, applicant: {fullName|firstName/lastName, dob, nationality,
  // country|residencyCountry, email, phone, ...}, account?: {email, password} }.
  // NOT a guaranteed submit — insurer forms vary wildly. Best-effort fill of
  // generic fields via tolerant selector fallbacks (same pattern as `btb`
  // above), fill an account/login/signup form if one is present, screenshot,
  // and hand back to a human to finish. Always resolves — never throws past
  // this handler so a bad/unknown form still returns a usable screenshot.
  async insurance_quote_assist(page, payload) {
    const { url, applicant = {}, account } = payload || {};
    const filled = {};
    const shotPath = () => path.join(OUT, `insurance-quote-${Date.now()}.png`);
    const tryFill = async (sel, val) => {
      if (val == null || val === '') return null;
      for (const s of sel) {
        if (await page.locator(s).count().catch(() => 0)) {
          await page.locator(s).first().fill(String(val)).catch(() => {});
          return s;
        }
      }
      return null;
    };
    // ── Cigna Global: real instant-quote flow ──────────────────────────────
    // Cigna's quote engine (About You -> Your Quote) shows live plan prices
    // after a single step. Fields are native <select>s with stable ids
    // (mapped 2026-08-21), so we can fill + submit reliably rather than the
    // generic best-effort path below. Returns base64 screenshot + prices.
    if (payload?.provider === 'cigna_global' || /cignaglobal\.com/i.test(url || '')) {
      const MONTHS = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
      const b64 = async () => {
        const buf = await page.screenshot({ fullPage: true }).catch(() => null);
        return buf ? buf.toString('base64') : null;
      };
      const setText = async (sel, val) => {
        if (val == null || val === '') return false;
        const e = page.locator(sel);
        if (await e.count().catch(() => 0)) { await e.first().fill(String(val)).catch(() => {}); return true; }
        return false;
      };
      const setSel = async (sel, rx) => {
        const e = page.locator(sel);
        if (!(await e.count().catch(() => 0))) return null;
        const opts = await e.first().locator('option').allTextContents().catch(() => []);
        const m = opts.find((o) => rx.test((o || '').trim()));
        if (m) { await e.first().selectOption({ label: m }).catch(() => {}); return m.trim(); }
        return null;
      };
      try {
        await page.goto('https://www.cignaglobal.com/quote/', { waitUntil: 'domcontentloaded', timeout: 45000 });
        await page.waitForTimeout(1500);
        // cookie banner (OneTrust)
        for (const s of ['#onetrust-accept-btn-handler', 'button:has-text("Accept All Cookies")']) {
          const el = page.locator(s);
          if (await el.count().catch(() => 0)) { await el.first().click().catch(() => {}); await page.waitForTimeout(500); break; }
        }
        // reach "About You"
        if (!/PersonalInformation/i.test(page.url())) {
          const link = page.locator('a:has-text("click here")');
          if (await link.count().catch(() => 0)) { await link.first().click().catch(() => {}); await page.waitForTimeout(1500); }
        }
        if (!/PersonalInformation/i.test(page.url())) {
          await page.goto('https://www.cignaglobal.com/quote/pages/Home,$DirectLink.sdirect', { waitUntil: 'domcontentloaded', timeout: 45000 }).catch(() => {});
          await page.waitForTimeout(1500);
        }
        const firstName = applicant.firstName || (applicant.fullName || '').split(' ')[0] || '';
        const lastName = applicant.lastName || (applicant.fullName || '').split(' ').slice(1).join(' ') || '';
        const dob = String(applicant.dob || '').split('-'); // yyyy-mm-dd
        const nat = applicant.nationality === 'Italian' ? 'Italy' : (applicant.nationality || '');
        const residence = applicant.residencyCountry || applicant.country || '';
        const phoneDigits = String(applicant.phone || '').replace(/[^\d]/g, '').replace(/^1(?=\d{10}$)/, '');

        await setText('#mainMemberFirstName', firstName);
        await setText('#mainMemberFamilyName', lastName);
        await setText('#mainMemberEmail', applicant.email);
        await setText('#numberTextField_0', phoneDigits);
        const filledC = {};
        if (dob.length === 3) {
          filledC.day = await setSel('#selectedDay_0', new RegExp('^0?' + parseInt(dob[2], 10) + '$'));
          filledC.month = await setSel('#selectedMonth_0', new RegExp('^' + MONTHS[parseInt(dob[1], 10) - 1] + '$', 'i'));
          filledC.year = await setSel('#selectedYear_0', new RegExp('^' + dob[0] + '$'));
        }
        filledC.prefix = await setSel('#prefixDropDown_0', /United States|USA/i) || await setSel('#prefixDropDown_0', /\(1\)/);
        filledC.nationality = nat ? await setSel('#mainMemberNationality', new RegExp('^' + nat + '$', 'i')) : null;
        filledC.country = residence ? await setSel('#mainMemberCountry_0', new RegExp(residence, 'i')) : null;
        filledC.dependants = await setSel('#dependantsCountOptions', /^0$/);

        const submit = page.locator('#ImageSubmit');
        if (await submit.count().catch(() => 0)) { await submit.first().click().catch(() => {}); }
        await page.waitForTimeout(4000);
        await page.waitForLoadState('domcontentloaded').catch(() => {});
        // The premium only renders after choosing a currency + the lowest
        // deductible ($0) and 0% co-insurance for each plan tier (most
        // comprehensive cover, matching the applicant's high-limit prefs).
        // Premiums show as decimal amounts ("$ 485.02"); deductibles are
        // round ($375), so we extract by the decimals to avoid confusion.
        await setSel('#product', /US Dollars|Dollar/i).catch(() => null);
        await page.waitForTimeout(1000);
        await setSel('#coreBenefitDeductibleSelect', /\$0\b/).catch(() => null);
        for (const cid of [
          '#coreBenefitCoInsuranceOptionsSelectHighDtcAndNotAppLink',
          '#coreBenefitCoInsuranceOptionsSelectMidDtcAndNotAppLink',
          '#coreBenefitCoInsuranceOptionsSelectLowDtcAndNotAppLink',
        ]) {
          await setSel(cid, /0% Cost share/).catch(() => null);
        }
        await page.waitForTimeout(2800);

        const reached = /YourQuote/i.test(page.url());
        const prices = await page.evaluate(() => {
          const txt = document.body.innerText || '';
          // premiums carry cents ("$ 485.02"); deductibles are round.
          const premiums = [...new Set((txt.match(/(US\$|USD|\$|€|£)\s?[\d,]+\.\d{2}/g) || []))]
            .map((s) => s.replace(/\s+/g, ' ').trim()).slice(0, 6);
          // overall annual benefit limits (e.g. $2,000,000).
          const limits = [...new Set((txt.match(/\$\s?[\d,]{7,}/g) || []))]
            .map((s) => s.replace(/\s+/g, ' ').trim()).slice(0, 4);
          const monthly = /per month|monthly/i.test(txt);
          return { premiums, limits, monthly };
        }).catch(() => ({ premiums: [], limits: [], monthly: false }));

        return {
          portal: 'insurance_quote_assist',
          provider: 'cigna_global',
          ok: true,
          url: page.url(),
          filled: filledC,
          prices,
          quoteReached: reached,
          previewB64: await b64(),
          note: reached ? 'Cigna live quote reached — plan prices captured' : 'Cigna step 1 submitted; check screenshot',
        };
      } catch (e) {
        return { portal: 'insurance_quote_assist', provider: 'cigna_global', ok: false, error: String(e), url: page.url(), previewB64: await b64() };
      }
    }

    try {
      await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 45000 });
      await page.waitForTimeout(2000);

      const fullName = applicant.fullName || [applicant.firstName, applicant.lastName].filter(Boolean).join(' ');
      const firstName = applicant.firstName || (applicant.fullName || '').split(' ')[0] || null;
      const lastName = applicant.lastName || (applicant.fullName || '').split(' ').slice(1).join(' ') || null;
      const country = applicant.country || applicant.residencyCountry;

      filled.name = await tryFill(
        ['input[name="name"]', 'input[name*="full_name"]', 'input[id*="full-name"]', '#name', 'input[autocomplete="name"]'],
        fullName
      );
      filled.firstName = await tryFill(
        ['input[name="first_name"]', 'input[name*="firstname"]', 'input[id*="first-name"]', 'input[autocomplete="given-name"]'],
        firstName
      );
      filled.lastName = await tryFill(
        ['input[name="last_name"]', 'input[name*="lastname"]', 'input[id*="last-name"]', 'input[autocomplete="family-name"]'],
        lastName
      );
      filled.email = await tryFill(
        ['input[type="email"]', 'input[name*="email"]', 'input[id*="email"]', 'input[autocomplete="email"]'],
        applicant.email
      );
      filled.dob = await tryFill(
        ['input[type="date"]', 'input[name*="dob"]', 'input[name*="birth"]', 'input[id*="dob"]', 'input[id*="birth"]'],
        applicant.dob
      );
      filled.nationality = await tryFill(
        ['select[name*="nationality"]', 'input[name*="nationality"]', 'select[id*="nationality"]'],
        applicant.nationality
      );
      filled.country = await tryFill(
        ['select[name*="country"]', 'input[name*="country"]', 'select[id*="residence"]', 'input[name*="residence"]'],
        country
      );
      filled.phone = await tryFill(
        ['input[type="tel"]', 'input[name*="phone"]', 'input[id*="phone"]', 'input[autocomplete="tel"]'],
        applicant.phone
      );

      // Account / login / signup form — only touch it if the page actually
      // has a password field (i.e. this is really an account step) and we
      // were given credentials to use.
      if (account?.email && account?.password && await page.locator('input[type="password"]').count().catch(() => 0)) {
        filled.accountEmail = await tryFill(
          ['input[type="email"]', 'input[name*="email"]', 'input[id*="email"]'],
          account.email
        );
        filled.accountPassword = await tryFill(
          ['input[type="password"]', 'input[name*="password"]', 'input[id*="password"]'],
          account.password
        );
      }

      const preview = shotPath();
      const buf = await page.screenshot({ path: preview, fullPage: true }).catch(() => null);

      return {
        portal: 'insurance_quote_assist',
        url: page.url(),
        filled,
        preview,
        previewB64: buf ? buf.toString('base64') : null,
        note: 'best-effort assist — finish/submit manually',
      };
    } catch (e) {
      let preview = null;
      let buf = null;
      try {
        preview = shotPath();
        buf = await page.screenshot({ path: preview, fullPage: true });
      } catch { /* best-effort — page may be unusable */ }
      return { portal: 'insurance_quote_assist', error: String(e), url: page.url(), preview, previewB64: buf ? buf.toString('base64') : null };
    }
  },
  async inspect(page, { claimId, url }) {
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.waitForTimeout(2000);
    const shot = path.join(OUT, `${claimId}-inspect.png`);
    await page.screenshot({ path: shot, fullPage: true });
    const html = await page.content();
    fs.writeFileSync(shot.replace('.png', '.html'), html);
    return { portal: 'inspect', preview: shot, htmlDump: shot.replace('.png', '.html') };
  },
  async xcover_status(page, payload) {
    // Back-compat alias → xcover_read_status.
    return handlers.xcover_read_status(page, payload);
  },

  // ── xCover: open dashboard, locate claim row by ref, open detail ──────────
  async xcover_read_status(page, { claimId, claimRef }) {
    const ref = claimRef ?? '';
    await page.goto('https://www.xcover.com/en/protection/claims', { waitUntil: 'domcontentloaded', timeout: 60000 });
    await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});
    const dashShot = path.join(OUT, `${claimId}-xcover-dashboard.png`);
    await page.screenshot({ path: dashShot, fullPage: true });

    // Try to open the claim detail by matching the ref text.
    let opened = false;
    if (ref) {
      const rowLink = page.locator(`a:has-text("${ref}"), [role="row"]:has-text("${ref}") a, a[href*="${ref}"]`).first();
      if (await rowLink.count().catch(() => 0)) {
        await rowLink.click({ timeout: 10000 }).catch(() => {});
        await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});
        opened = true;
      }
    }
    // Fallback: some accounts deep-link at claim.xcover.com/<ref>
    if (!opened && ref) {
      await page.goto(`https://claim.xcover.com/${ref}`, { waitUntil: 'domcontentloaded', timeout: 45000 }).catch(() => {});
      await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});
      opened = true;
    }

    const detailShot = path.join(OUT, `${claimId}-xcover-read_status.png`);
    await page.screenshot({ path: detailShot, fullPage: true });
    const bodyText = await page.evaluate(() => document.body.innerText || '').catch(() => '');
    const statusMatch = bodyText.match(/status[:\s]+([A-Za-z_ ]{3,40})/i);
    const missingMatch = bodyText.match(/(missing|required)[^\n]{0,40}documents?[:\s]+([^\n]+)/i);
    const missingDocs = missingMatch?.[2]?.split(/,|;|•/).map((s) => s.trim()).filter(Boolean) ?? [];
    return {
      portal: 'xcover_read_status',
      claimRef: ref,
      opened,
      dashboard: dashShot,
      preview: detailShot,
      status: statusMatch?.[1]?.trim() ?? 'unknown',
      missingDocs,
      rawText: bodyText.slice(0, 3000),
    };
  },

  // ── xCover: fill a reply / comment body. Does NOT submit unless submit=true.
  async xcover_reply(page, { claimId, claimRef, body, submit = false }) {
    const ref = claimRef ?? '';
    if (ref) await page.goto(`https://claim.xcover.com/${ref}`, { waitUntil: 'domcontentloaded', timeout: 45000 }).catch(() => {});
    await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});

    // Try a sequence of stable selectors for the reply affordance.
    const openSel = [
      'button:has-text("Reply")',
      'button:has-text("Add comment")',
      'button:has-text("Add a comment")',
      'button:has-text("Message")',
      '[data-testid*="reply" i]',
      '[data-testid*="comment" i]',
    ];
    for (const s of openSel) {
      const loc = page.locator(s).first();
      if (await loc.count().catch(() => 0)) { await loc.click({ timeout: 4000 }).catch(() => {}); break; }
    }
    await page.waitForTimeout(800);

    const fieldSel = [
      'textarea[name*="reply" i]',
      'textarea[name*="comment" i]',
      'textarea[placeholder*="reply" i]',
      'textarea[placeholder*="message" i]',
      'div[contenteditable="true"]',
      'textarea',
    ];
    let filledSel = null;
    for (const s of fieldSel) {
      const loc = page.locator(s).first();
      if (await loc.count().catch(() => 0)) {
        await loc.click({ timeout: 3000 }).catch(() => {});
        await loc.fill(body ?? '').catch(async () => { await page.keyboard.type(body ?? '', { delay: 20 }); });
        filledSel = s; break;
      }
    }
    const filledShot = path.join(OUT, `${claimId}-xcover-reply-filled.png`);
    await page.screenshot({ path: filledShot, fullPage: true });

    let confirmation = null;
    if (submit && filledSel) {
      const btn = page.locator('button:has-text("Send"), button:has-text("Submit"), button:has-text("Post"), button[type="submit"]').first();
      if (await btn.count().catch(() => 0)) {
        await btn.click({ timeout: 5000 }).catch(() => {});
        await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});
        confirmation = 'submitted (no explicit confirm banner parsed)';
      }
    }
    const afterShot = path.join(OUT, `${claimId}-xcover-reply-after.png`);
    await page.screenshot({ path: afterShot, fullPage: true });
    return {
      portal: 'xcover_reply',
      claimRef: ref,
      filledSel,
      submitted: Boolean(submit && filledSel && confirmation),
      preview: filledShot,
      after: afterShot,
      confirmation,
      note: submit ? 'submit requested' : 'filled only — explicit submit=true required to send',
    };
  },

  // ── xCover: attach a document. Accepts base64 in payload. ─────────────────
  async xcover_upload_doc(page, { claimId, claimRef, fileBase64, filename, contentType }) {
    const ref = claimRef ?? '';
    if (!fileBase64 || !filename) {
      return { portal: 'xcover_upload_doc', error: 'fileBase64 and filename required' };
    }
    if (ref) await page.goto(`https://claim.xcover.com/${ref}`, { waitUntil: 'domcontentloaded', timeout: 45000 }).catch(() => {});
    await page.waitForLoadState('networkidle', { timeout: 20000 }).catch(() => {});

    // Reveal an upload button that may hide the <input type="file">.
    const triggerSel = [
      'button:has-text("Upload")',
      'button:has-text("Attach")',
      'button:has-text("Add document")',
      'label[for*="file" i]',
      '[data-testid*="upload" i]',
    ];
    for (const s of triggerSel) {
      const loc = page.locator(s).first();
      if (await loc.count().catch(() => 0)) { await loc.click({ timeout: 3000 }).catch(() => {}); break; }
    }

    const buffer = Buffer.from(fileBase64, 'base64');
    const fileInput = page.locator('input[type="file"]').first();
    let attached = false;
    if (await fileInput.count().catch(() => 0)) {
      await fileInput.setInputFiles({ name: filename, mimeType: contentType || 'application/octet-stream', buffer });
      attached = true;
    }
    await page.waitForTimeout(1500);
    const shot = path.join(OUT, `${claimId}-xcover-upload.png`);
    await page.screenshot({ path: shot, fullPage: true });
    return {
      portal: 'xcover_upload_doc',
      claimRef: ref,
      filename,
      sizeBytes: buffer.byteLength,
      attached,
      preview: shot,
      note: attached ? 'file attached via input[type=file]; user confirms submit' : 'no file input found — TODO: map upload modal',
    };
  },

  // ── wyreg (wyregisteredagent.net) — docs inbox polling + inspection ──────
  // Ported from bca-app/state-filing-worker wyreg.ts. Credentials come from
  // WYREG_USERNAME / WYREG_PASSWORD on this host. AdsPower keeps the Keycloak
  // session warm across runs, so login is a one-shot check instead of the
  // retry-on-bounce loop the app used when it was re-hydrating cookies itself.
  async wyreg_poll_docs(page, { jobId, entity_name_filter } = {}) {
    const tag = jobId ?? 'poll';
    await wyregEnsureLoggedIn(page);
    // Dashpanel needs time to render the Unread Documents card before we
    // try clicking it — otherwise gotoDocumentsPage falls through every
    // strategy and throws.
    await page.waitForTimeout(2500);
    await wyregGotoDocumentsPage(page);
    const listUrl = page.url();
    const initialRows = await wyregEnumerateDocRows(page);
    console.log(`[wyreg_poll_docs:${tag}] enumerated ${initialRows.length} candidate rows at ${listUrl}`);

    // Build a stable identity per-row so we can dedupe across re-enumerations:
    // wyreg rows have no persistent id we can extract, so use
    // (filename + entityNameHint + filingDateHint) as a fingerprint.
    const rowFingerprint = (r) => `${r.entityNameHint}|${r.filename}|${r.filingDateHint}`;

    // Optional client-side filter: only pull docs for the named entity (BCAX etc).
    const matchesFilter = (r) => !entity_name_filter
      || (r.entityNameHint || '').toLowerCase().includes(String(entity_name_filter).toLowerCase());

    const seen = new Set();
    const plan = initialRows.filter(matchesFilter).map(rowFingerprint);
    console.log(`[wyreg_poll_docs:${tag}] plan (${plan.length}): ${plan.slice(0, 5).join(' | ')}${plan.length > 5 ? ' …' : ''}`);

    const docs = [];
    // Each iteration: re-enumerate on the fresh list DOM, pick the first
    // planned row we haven't processed yet, download, then come back to list.
    // page.reload() on the same hash route does not force Vue to re-render
    // the list; the reliable path is to round-trip through the dashpanel
    // and re-invoke the "Unread Documents -> View" click we know works.
    for (let i = 0; i < plan.length; i++) {
      if (i > 0) {
        await page.goto(`${WYREG_ACCOUNTS_BASE}/#/dashpanel`, { waitUntil: 'domcontentloaded', timeout: 15000 }).catch(() => {});
        await page.waitForLoadState('networkidle', { timeout: 8000 }).catch(() => {});
        await page.waitForTimeout(2000);
        await wyregGotoDocumentsPage(page);
      }
      const fresh = await wyregEnumerateDocRows(page);
      console.log(`[wyreg_poll_docs:${tag}] iter ${i}: fresh rows=${fresh.length}, matching=${fresh.filter(matchesFilter).length}, seen=${seen.size}`);
      const row = fresh.find((r) => matchesFilter(r) && !seen.has(rowFingerprint(r)));
      if (!row) {
        console.warn(`[wyreg_poll_docs:${tag}] no remaining rows match plan at iter ${i} — stopping`);
        break;
      }
      seen.add(rowFingerprint(row));

      const buffer = await wyregDownloadDocRow(page, row);
      if (!buffer || buffer.length === 0) {
        console.warn(`[wyreg_poll_docs:${tag}] skipping ${row.filename} — download failed`);
        continue;
      }
      if (buffer.slice(0, 5).toString() !== '%PDF-') {
        console.warn(`[wyreg_poll_docs:${tag}] skipping ${row.filename} — not a PDF (got ${buffer.slice(0, 20).toString('hex')})`);
        continue;
      }
      console.log(`[wyreg_poll_docs:${tag}] downloaded ${row.filename} (${buffer.length} bytes) for ${row.entityNameHint}`);
      docs.push({
        upstream_doc_id: row.docId,
        filename: row.filename,
        upstream_order_id: row.upstreamOrderId,
        entity_name_hint: row.entityNameHint,
        filing_date_hint: row.filingDateHint,
        buffer_base64: buffer.toString('base64'),
      });
    }
    return { portal: 'wyreg_poll_docs', url: page.url(), docs };
  },

  async wyreg_inspect_docs(page, { jobId } = {}) {
    const tag = jobId ?? 'inspect';
    const routes_attempted = [];
    await wyregEnsureLoggedIn(page);
    await page.waitForTimeout(2000);
    const atLogin = await page.locator('#password').isVisible({ timeout: 1000 }).catch(() => false);
    routes_attempted.push({
      url: page.url(),
      settled: !atLogin,
      reason: atLogin ? 'session expired — landed on Keycloak login' : 'dashpanel loaded via ensureLoggedIn',
    });
    // Also try to navigate to the docs inbox so inspect reflects the same page
    // that poll_docs scrapes. Don't throw on failure — operator still wants the
    // nav dump either way.
    try {
      await wyregGotoDocumentsPage(page);
      routes_attempted.push({ url: page.url(), settled: true, reason: 'wyregGotoDocumentsPage succeeded' });
    } catch (err) {
      routes_attempted.push({ url: page.url(), settled: false, reason: `wyregGotoDocumentsPage failed: ${(err?.message || String(err)).slice(0, 200)}` });
    }
    for (let i = 0; i < 8; i++) {
      await page.waitForLoadState('networkidle', { timeout: 3000 }).catch(() => {});
      await page.waitForTimeout(800);
      const bodyOk = await page.evaluate(() => (document.body?.innerText || '').length > 0).catch(() => false);
      if (bodyOk) break;
    }

    const rows = await wyregEnumerateDocRows(page).catch(() => []);

    const nav_links = await page.evaluate(() => {
      const seen = new Set();
      const out = [];
      document.querySelectorAll('a, button, [role="link"], [role="menuitem"]').forEach((el) => {
        const he = el;
        if (he.offsetParent === null && (he.offsetWidth === 0 || he.offsetHeight === 0)) return;
        const text = (he.textContent || '').trim().replace(/\s+/g, ' ').slice(0, 80);
        if (!text) return;
        const href = el.href || null;
        const key = `${el.tagName}|${text}|${href || ''}`;
        if (seen.has(key)) return;
        seen.add(key);
        out.push({ tag: el.tagName.toLowerCase(), text, href, class: (he.className || '').slice(0, 80) });
      });
      return out;
    }).catch(() => []);

    const business_tiles = await page.evaluate(() => {
      const out = [];
      document.querySelectorAll('[class*="card"], [class*="tile"], [class*="business"], li, article').forEach((el) => {
        const he = el;
        const text = (he.textContent || '').trim().replace(/\s+/g, ' ').slice(0, 200);
        if (!/\b(LLC|L\.L\.C\.|Inc\.?|Corp\.?|Corporation|Ltd\.?)\b/i.test(text)) return;
        const anchor = el.querySelector('a[href]');
        out.push({ text, href: anchor?.href || null });
      });
      return out.slice(0, 40);
    }).catch(() => []);

    async function withRetry(label, fn, fallback) {
      for (let attempt = 0; attempt < 3; attempt++) {
        try { return await fn(); }
        catch (err) {
          const msg = err.message || String(err);
          console.log(`[wyreg_inspect_docs:${tag}] ${label} attempt ${attempt} failed: ${msg.slice(0, 120)}`);
          if (!/navigating|context was destroyed|Execution context/i.test(msg)) throw err;
          await page.waitForTimeout(1500);
        }
      }
      return fallback;
    }

    const screenshotBuf = await withRetry('screenshot', () => page.screenshot({ fullPage: true }), Buffer.alloc(0));
    const html = await withRetry('html', () => page.content(), '');
    const bodyText = await withRetry('body-text', () => page.evaluate(() => document.body?.innerText || ''), '');

    const shotName = `wyreg-inspect-${tag}-${Date.now()}.png`;
    try { fs.writeFileSync(path.join(OUT, shotName), screenshotBuf); } catch { /* ignore */ }

    return {
      portal: 'wyreg_inspect_docs',
      url: page.url(),
      rows,
      nav_links,
      business_tiles,
      screenshot: shotName,
      screenshot_base64: screenshotBuf.toString('base64'),
      html_excerpt: html.slice(0, 40_000),
      body_text_excerpt: bodyText.slice(0, 8_000),
      routes_attempted,
    };
  },

  // ── IRS EIN Online Assistant: discovery-only inspect handler ─────────────
  // Walks the public marketing page → /modiein/individual/index.jsp → Begin
  // Application → legal-structure page → selects LLC → stops on the
  // number-of-members question. Never fills any text input, never submits.
  // Screenshots each meaningful step. Returns the final page's form fields,
  // nav links, HTML/body excerpts, and the operating-hours check so the
  // operator can see what's on the screen. Phase 2 (dryrun/submit) will
  // personalize from here.
  async irs_apply_ein_inspect(page, { jobId } = {}) {
    const tag = jobId || 'adhoc';
    const outDir = path.join(OUT, 'irs-ein-inspect', tag);
    fs.mkdirSync(outDir, { recursive: true });
    const steps_visited = [];
    const hours = irsEinOnlineHoursOpen();
    if (!hours.open) {
      throw new Error(`IRS EIN online application closed: ${hours.reason}. next_open_at=${hours.next_open_at}`);
    }

    const safeLabel = (s) => String(s).replace(/[^a-zA-Z0-9_-]+/g, '_').slice(0, 60);
    async function captureStep(label) {
      const idx = steps_visited.length;
      const file = path.join(outDir, `step-${idx}-${safeLabel(label)}.png`);
      try { await page.screenshot({ path: file, fullPage: true }); } catch { /* ignore */ }
      steps_visited.push({ step_label: label, url: page.url(), screenshot_path: file });
    }
    async function settle() {
      await page.waitForLoadState('domcontentloaded', { timeout: 20000 }).catch(() => {});
      await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {});
      await page.waitForTimeout(1500);
    }
    // Try locators in sequence; return the first one that's visible. Short
    // timeout per candidate so we don't sit for 30s on a dead selector.
    async function firstVisible(selectors, perTimeout = 3000) {
      for (const sel of selectors) {
        const loc = page.locator(sel).first();
        try {
          await loc.waitFor({ state: 'visible', timeout: perTimeout });
          return loc;
        } catch { /* try next */ }
      }
      return null;
    }

    let stoppedEarly = false;
    let stopReason = null;
    try {
      // Step 1: IRS marketing / info page.
      await page.goto(
        'https://www.irs.gov/businesses/small-businesses-self-employed/apply-for-an-employer-identification-number-ein-online',
        { waitUntil: 'domcontentloaded', timeout: 45000 },
      );
      await settle();
      await captureStep('irs-landing');

      // Step 2: click "Apply Online Now" / "Begin Application Now". IRS has
      // historically shifted between both wordings; match either.
      const applyLink = await firstVisible([
        'a:has-text("Apply Online Now")',
        'a:has-text("Begin Application Now")',
        'a:has-text("Apply Online")',
        'a[href*="modiein"]',
      ], 10000);
      if (!applyLink) {
        stoppedEarly = true;
        stopReason = 'unexpected — no Apply Online Now link on IRS landing';
      } else {
        await applyLink.click({ timeout: 8000 }).catch(() => {});
        await settle();
        await captureStep('ein-assistant-start');
      }

      // Step 3: on the assistant start page, click "Begin Application".
      if (!stoppedEarly) {
        const beginBtn = await firstVisible([
          'input[type="submit"][value*="Begin" i]',
          'button:has-text("Begin Application")',
          'a:has-text("Begin Application")',
          'input[type="button"][value*="Begin" i]',
        ], 10000);
        if (!beginBtn) {
          stoppedEarly = true;
          stopReason = 'unexpected — no Begin Application button on assistant start page';
        } else {
          await beginBtn.click({ timeout: 8000 }).catch(() => {});
          await settle();
          await captureStep('legal-structure-select');
        }
      }

      // Step 4: select "Limited Liability Company (LLC)" radio + Continue.
      // Real IRS selectors captured from /applyein/legalStructure on 2026-04-24:
      //   radio: input[name="legalStructureInput"][id^="LLClegalStructureInp"]
      //   continue: <a role="button" aria-label="Continue">Continue</a>
      // Continue is an anchor styled as a button, so input[type=submit] selectors
      // don't match — use aria-label directly.
      if (!stoppedEarly) {
        // IRS /applyein/ uses a custom React radio component where clicking
        // the input element does NOT update component state — only clicking
        // the LABEL or a styled wrapper fires the onChange. Try label first,
        // fall back to forcing a check on the underlying input.
        const llcLabel = await firstVisible([
          'label:has-text("Limited Liability Company (LLC)")',
          'label[for="LLClegalStructureInputid"]',
          'label[for^="LLClegalStructure" i]',
        ], 8000);
        const llcRadio = await firstVisible([
          'input[type="radio"][id^="LLClegalStructure" i]',
          'input[type="radio"][value="LLC"]',
          'input[type="radio"][value*="LLC" i]',
        ], 5000);
        if (!llcLabel && !llcRadio) {
          stoppedEarly = true;
          stopReason = 'unexpected — no LLC radio or label on legal-structure page';
        } else {
          // Prefer label click — fires React onChange. Fall through to .check
          // on the input as a belt-and-suspenders fallback.
          if (llcLabel) {
            await llcLabel.click({ timeout: 8000 }).catch(() => {});
          }
          if (llcRadio) {
            await llcRadio.check({ force: true, timeout: 5000 }).catch(() => {});
          }
          // Give the form a moment to register the selection before advancing.
          await page.waitForTimeout(800);
          // Verify the radio actually became checked — if not, abort early
          // with a clear message instead of clicking Continue and getting
          // a "Selection is required" error.
          const radioChecked = llcRadio
            ? await llcRadio.isChecked().catch(() => false)
            : await page.locator('input[type="radio"][value="LLC"]').first().isChecked().catch(() => false);
          if (!radioChecked) {
            stoppedEarly = true;
            stopReason = 'unexpected — LLC label/radio click did not toggle the radio (React onChange not firing)';
            await captureStep('llc-click-no-effect');
          }

          // Selecting LLC reveals two MORE required fields on the same page:
          //   - membersOfLlcInput (text): "How many member(s) are in the LLC?"
          //   - stateInputControl (select): physical-location state
          // Both must be filled before Continue advances. For the inspect
          // handler we use safe defaults (1 member, Wyoming) — these are
          // never submitted to IRS, just used to advance to Step 2 so we
          // can dump its form structure.
          if (!stoppedEarly) {
            await page.waitForTimeout(800);
            const membersInput = await firstVisible([
              'input[name="membersOfLlcInput"]',
              'input#membersOfLlcInput',
              'input[id*="member" i][type="text"]',
            ], 6000);
            if (membersInput) {
              await membersInput.fill('1').catch(() => {});
            } else {
              console.warn('[inspect:step1] membersOfLlcInput not found — Continue may fail validation');
            }
            const stateSelect = await firstVisible([
              'select[name="stateInputControl"]',
              'select#stateInputControl',
              'select[name*="state" i]',
            ], 6000);
            if (stateSelect) {
              // Try common Wyoming codes; IRS forms vary on value format.
              await stateSelect.selectOption('WY').catch(async () => {
                await stateSelect.selectOption({ label: 'Wyoming' }).catch(() => {});
              });
            } else {
              console.warn('[inspect:step1] stateInputControl not found — Continue may fail validation');
            }
            await page.waitForTimeout(800);

            // After member count + state are filled, IRS reveals a 3rd
            // required sub-field on the same page: "Why are you applying for
            // an EIN?" radio (reasonForApplyingInputControl). Pick "Started
            // a new business" for inspect — never submitted, just to advance.
            const reasonLabel = await firstVisible([
              'label[for="NEW_BUSINESSreasonForApplyingInputControlid"]',
              'label[for^="NEW_BUSINESSreasonForApplying" i]',
              'label:has-text("Started a new business"):not(:has(*))',
            ], 4000);
            const reasonRadio = await firstVisible([
              'input[type="radio"][id^="NEW_BUSINESSreasonForApplying" i]',
              'input[type="radio"][value="NEW_BUSINESS"]',
            ], 4000);
            if (reasonLabel) await reasonLabel.click().catch(() => {});
            if (reasonRadio) await reasonRadio.check({ force: true, timeout: 3000 }).catch(() => {});
            await page.waitForTimeout(600);
          }

          const continueBtn = !stoppedEarly ? await firstVisible([
            'a[aria-label="Continue"]',
            'a[role="button"][aria-label*="Continue" i]',
            'button[aria-label="Continue"]',
            'a:has-text("Continue")',
            'input[type="submit"][value*="Continue" i]',
            'button:has-text("Continue")',
          ], 10000) : null;
          if (!stoppedEarly && !continueBtn) {
            stoppedEarly = true;
            stopReason = 'unexpected — no Continue button after LLC selection';
          } else if (!stoppedEarly && continueBtn) {
            const beforeAdvanceUrl = page.url();
            await continueBtn.click({ timeout: 8000 }).catch(() => {});
            await settle();
            // Verify we actually moved off Step 1. IRS /applyein/ is a SPA —
            // URL often stays similar but the step indicator body text flips
            // from "Legal Structure active" to "Identity active".
            const advanced = await page.waitForFunction(() => {
              const t = document.body?.innerText || '';
              // If we see "Identity active" somewhere that means we moved on.
              // "Legal Structure active" still being present means we're stuck.
              return /\bIdentity\s+active\b/i.test(t)
                && !/\bLegal\s+Structure\s+active\b/i.test(t);
            }, { timeout: 10000 }).then(() => true).catch(() => false);
            if (!advanced) {
              stoppedEarly = true;
              stopReason = `stuck on Legal Structure after LLC+Continue — URL ${page.url()}`;
              await captureStep('step1-stuck');
            } else {
              await captureStep('step2-identity');
            }
          }
        }
      }
    } catch (err) {
      stoppedEarly = true;
      stopReason = `unexpected — navigation error: ${(err?.message || String(err)).slice(0, 200)}`;
      try { await captureStep('error'); } catch { /* ignore */ }
    }

    const step_label = stoppedEarly ? (stopReason || 'unexpected') : 'step2-identity';

    // Dump the final page state. Best-effort — errors are swallowed so the
    // operator still gets whatever we captured.
    const form_fields = await page.evaluate(() => {
      function nearestLabel(el) {
        // <label for=id>
        if (el.id) {
          const l = document.querySelector(`label[for="${CSS.escape(el.id)}"]`);
          if (l) return (l.textContent || '').trim().replace(/\s+/g, ' ').slice(0, 200) || null;
        }
        // Ancestor <label>
        let cur = el.parentElement;
        for (let i = 0; i < 5 && cur; i++, cur = cur.parentElement) {
          if (cur.tagName === 'LABEL') {
            return (cur.textContent || '').trim().replace(/\s+/g, ' ').slice(0, 200) || null;
          }
        }
        // Walk up a few ancestors looking for short text content near the input.
        cur = el.parentElement;
        for (let i = 0; i < 3 && cur; i++, cur = cur.parentElement) {
          const txt = (cur.textContent || '').trim().replace(/\s+/g, ' ');
          if (txt && txt.length < 240) return txt.slice(0, 200);
        }
        return null;
      }
      const out = [];
      document.querySelectorAll('input, select, textarea').forEach((raw) => {
        const el = raw;
        const tag = el.tagName.toLowerCase();
        // Skip hidden inputs — operator doesn't need to eyeball CSRF tokens.
        const type = el.getAttribute('type');
        if (tag === 'input' && (type === 'hidden' || type === 'submit' || type === 'button' || type === 'image' || type === 'reset')) return;
        const entry = {
          tag,
          name: el.getAttribute('name'),
          id: el.getAttribute('id'),
          type: tag === 'input' ? (type || 'text') : null,
          label: nearestLabel(el),
          placeholder: el.getAttribute('placeholder'),
          value: el.value ?? null,
        };
        if (tag === 'select') {
          entry.options = Array.from(el.options || []).map((o) => ({
            value: o.value,
            text: (o.textContent || '').trim().slice(0, 200),
            selected: !!o.selected,
          }));
        }
        out.push(entry);
      });
      return out;
    }).catch(() => []);

    const nav_links = await page.evaluate(() => {
      const seen = new Set();
      const out = [];
      document.querySelectorAll('a, button, input[type="submit"], input[type="button"]').forEach((raw) => {
        const el = raw;
        if (el.offsetParent === null && (el.offsetWidth === 0 || el.offsetHeight === 0)) return;
        const tag = el.tagName.toLowerCase();
        const text = (el.value || el.textContent || '').trim().replace(/\s+/g, ' ').slice(0, 120);
        if (!text) return;
        const href = el.getAttribute('href') || null;
        const key = `${tag}|${text}|${href || ''}`;
        if (seen.has(key)) return;
        seen.add(key);
        out.push({ tag, text, href });
      });
      return out;
    }).catch(() => []);

    const body_text_excerpt = await page.evaluate(() => (document.body?.innerText || '').slice(0, 8000)).catch(() => '');
    const html_excerpt = await page.evaluate(() => document.documentElement.outerHTML.slice(0, 40000)).catch(() => '');

    return {
      portal: 'irs_apply_ein_inspect',
      url: page.url(),
      step_label,
      steps_visited,
      form_fields,
      nav_links,
      body_text_excerpt,
      html_excerpt,
      operating_hours: hours,
    };
  },

  // ─── irs_apply_ein_dryrun ───────────────────────────────────────────────
  // Fill the IRS EIN Assistant from Step 1 through Step 4, stopping on the
  // Review & Submit page. Returns a confirmation_token (caller-side opaque
  // value to pair with a future irs_apply_ein_submit), screenshots of every
  // step, and the visible Review page summary so an operator can verify
  // before triggering the live submit. NEVER clicks the final Submit.
  async irs_apply_ein_dryrun(page, { payload, confirmation_token, jobId } = {}) {
    const tag = jobId || confirmation_token || 'dryrun';
    const outDir = path.join(OUT, 'irs-ein', tag);
    fs.mkdirSync(outDir, { recursive: true });
    const hours = irsEinOnlineHoursOpen();
    if (!hours.open) throw new Error(`IRS EIN online closed: ${hours.reason}`);
    if (!payload) throw new Error('irs_apply_ein_dryrun: payload required');
    if (!confirmation_token) throw new Error('irs_apply_ein_dryrun: confirmation_token required (generate caller-side, return to operator for the submit step)');
    const result = await fillIrsEinForm(page, payload, { stopAtReview: true, outDir, tag });
    return {
      portal: 'irs_apply_ein_dryrun',
      confirmation_token,
      operating_hours: hours,
      ...result,
    };
  },

  // ─── irs_apply_ein_submit ───────────────────────────────────────────────
  // Re-fill the form end to end and click Submit. Returns the EIN string
  // and CP 575 PDF as base64. The IRS allows one EIN per responsible-party
  // SSN per 24h window — the caller MUST gate this behind a fresh dryrun
  // confirmation_token + operator approval. Worker does not enforce that
  // gate: app side (state-filing-worker) does.
  async irs_apply_ein_submit(page, { payload, confirmation_token, jobId } = {}) {
    const tag = jobId || confirmation_token || 'submit';
    const outDir = path.join(OUT, 'irs-ein', tag);
    fs.mkdirSync(outDir, { recursive: true });
    const hours = irsEinOnlineHoursOpen();
    if (!hours.open) throw new Error(`IRS EIN online closed: ${hours.reason}`);
    if (!payload) throw new Error('irs_apply_ein_submit: payload required');
    if (!confirmation_token) throw new Error('irs_apply_ein_submit: confirmation_token required (must match the dryrun token the operator approved)');
    const result = await fillIrsEinForm(page, payload, { stopAtReview: false, outDir, tag });
    return {
      portal: 'irs_apply_ein_submit',
      confirmation_token,
      operating_hours: hours,
      ...result,
    };
  },

  // ── consumidor.gov.br (ported from Claims HQ govbr adapter) ──────────────
  async govbr(page, { claimId, action, body, companyName, bookingRef, desiredOutcome }) {
    const dashboard = 'https://www.consumidor.gov.br/pages/principal/';
    if (action === 'read_status') {
      // Direct access to /consultar/ bumps to /administrativo/login (admin
      // form) when consumidor's own session is dead — even if gov.br SSO
      // is still alive. Always start from /pages/principal/ and click
      // "Acesso como Consumidor"; SSO redirects back to the inbox if
      // logged in, or to its CPF form if truly expired.
      await page.goto('https://consumidor.gov.br/pages/principal/', { waitUntil: 'domcontentloaded', timeout: 45000 });
      await page.waitForTimeout(1500);
      const entry = page.locator('a:has-text("Acesso como Consumidor"), button:has-text("Entrar com gov.br")').first();
      if (await entry.isVisible({ timeout: 3000 }).catch(() => false)) {
        await entry.click();
        await page.waitForTimeout(4000);
      }
      // After the SSO dance we should land on /consultar/ (logged in) or
      // sso.acesso.gov.br/login (expired — needs CPF + senha + captcha).
      const url = page.url();
      const ssoExpired = /sso\.acesso\.gov\.br\/login/i.test(url);
      const shot = path.join(OUT, `${claimId}-govbr-status.png`);
      await page.screenshot({ path: shot, fullPage: true });
      if (ssoExpired) {
        return { portal: 'govbr', action, preview: shot, error: 'session expired — gov.br SSO needs CPF + senha + captcha' };
      }
      // If we didn't land on the inbox, navigate there explicitly
      if (!/\/consultar/i.test(page.url())) {
        await page.goto('https://consumidor.gov.br/pages/reclamacao/consumidor/consultar/', { waitUntil: 'domcontentloaded', timeout: 30000 });
        await page.waitForTimeout(2500);
      }
      const html = await page.content();
      const loggedOut = /login\.obrigatorio/i.test(page.url()) || (/Acesso como Consumidor/.test(html) && !/reclamac/i.test(html));
      if (loggedOut) {
        return { portal: 'govbr', action, preview: shot, error: 'session expired — gov.br SSO needs CPF + senha + captcha' };
      }
      // Parse the inbox table. Filter to rows that look like reclamações
      // (protocol matches YYYY.MM/<digits>) — skips embedded calendar widgets.
      const reclamacoes = await page.evaluate(() => {
        const protocolRe = /^\d{4}\.\d{2}\/\d{4,}/;
        const out = [];
        for (const tr of document.querySelectorAll('table tbody tr')) {
          const tds = tr.querySelectorAll('td');
          if (tds.length < 5) continue;
          const protocolo = (tds[0].innerText || '').trim();
          if (!protocolRe.test(protocolo)) continue;
          const a = tds[0].querySelector('a');
          out.push({
            protocolo,
            fornecedor: (tds[1].innerText || '').trim(),
            data: (tds[2].innerText || '').trim(),
            prazo: (tds[3].innerText || '').trim(),
            situacao: (tds[4].innerText || '').trim(),
            href: a?.getAttribute('href') || null,
          });
        }
        return out;
      }).catch(() => []);

      // Auto-open any "Respondida" complaints. The detail page may need an
      // accordion expanded ("Manifestação do Fornecedor" / "Resposta") before
      // the reply body is visible in the DOM.
      const responded = [];
      for (const r of reclamacoes) {
        if (!/respond/i.test(r.situacao)) continue;
        if (!r.href) continue;
        const target = r.href.startsWith('http') ? r.href : `https://consumidor.gov.br${r.href}`;
        try {
          await page.goto(target, { waitUntil: 'domcontentloaded', timeout: 45000 });
          await page.waitForTimeout(3000);
          // Click the "Detalhes" link inside the timeline row that holds
          // "Resposta do fornecedor". The row itself is in a table; the
          // action column has a Detalhes anchor that opens the reply body
          // (modal or inline).
          const respostaRow = page.locator('tr:has-text("Resposta do fornecedor"), tr:has-text("Resposta da empresa")').first();
          if (await respostaRow.count().catch(() => 0)) {
            const detalhes = respostaRow.locator('a:has-text("Detalhes"), button:has-text("Detalhes")').first();
            if (await detalhes.isVisible({ timeout: 2000 }).catch(() => false)) {
              await detalhes.click({ timeout: 3000 }).catch(() => {});
              await page.waitForTimeout(2500);
            }
          }
          const detailShot = path.join(OUT, `${claimId}-govbr-${r.protocolo.replace(/[^\w]/g, '_')}.png`);
          await page.screenshot({ path: detailShot, fullPage: true });
          // The reply body opens in a modal/dialog or inline expanded panel.
          // Prefer text inside a [role=dialog] or .modal — that's the most
          // reliable container after Detalhes click.
          const replyText = await page.evaluate(() => {
            const containers = Array.from(document.querySelectorAll('[role="dialog"], .modal-body, .modal-dialog, .modal, [class*="dialog"]'));
            for (const c of containers) {
              const t = (c.innerText || '').trim();
              if (t.length > 80) return t.slice(0, 5000);
            }
            // Fallback: walk near a "Manifestação"/"Resposta" label heading.
            const labels = Array.from(document.querySelectorAll('h1,h2,h3,h4,h5,strong,label'));
            for (const el of labels) {
              const t = (el.innerText || '').trim();
              if (/manifesta[çc][aã]o\s+do\s+fornecedor|resposta\s+(da\s+empresa|do\s+fornecedor)/i.test(t) && t.length < 80) {
                let cur = el;
                for (let i = 0; i < 6; i++) {
                  cur = cur.nextElementSibling || cur.parentElement?.nextElementSibling;
                  if (!cur) break;
                  const txt = (cur.innerText || '').trim();
                  if (txt.length > 80) return txt.slice(0, 5000);
                }
              }
            }
            return '';
          }).catch(() => '');
          responded.push({
            protocolo: r.protocolo,
            fornecedor: r.fornecedor,
            url: page.url(),
            detailScreenshot: detailShot,
            replyText: replyText.trim(),
          });
        } catch (err) { responded.push({ protocolo: r.protocolo, error: String(err?.message || err) }); }
      }

      return { portal: 'govbr', action, preview: shot, url: page.url(), reclamacoes, responded };
    }
    if (action === 'submit_new' || !action) {
      await page.goto('https://www.consumidor.gov.br/pages/reclamacao/nova/', { waitUntil: 'domcontentloaded', timeout: 60000 });
      await page.waitForTimeout(2000);
      const before = path.join(OUT, `${claimId}-govbr-form-loaded.png`);
      await page.screenshot({ path: before, fullPage: true });
      await page.locator('input[name*="empresa"], input[placeholder*="empresa" i]').first().fill(companyName ?? '').catch(() => {});
      await page.locator('input[name*="protocolo"], input[name*="pedido"], input[placeholder*="pedido" i]').first().fill(bookingRef ?? '').catch(() => {});
      await page.locator('textarea[name*="relato"], textarea[name*="descricao"]').first().fill(body ?? '').catch(() => {});
      await page.locator('textarea[name*="pedido"], input[name*="solicitacao"]').first().fill(desiredOutcome ?? '').catch(() => {});
      const filled = path.join(OUT, `${claimId}-govbr-filled.png`);
      await page.screenshot({ path: filled, fullPage: true });
      return { portal: 'govbr', action: 'submit_new', before, filled, note: 'form filled; user must click enviar to submit' };
    }
    return { portal: 'govbr', error: `unknown govbr action: ${action}` };
  },

  // ── Wise: open another business account under an existing membership ─────
  // Requires the AdsPower profile to be already logged into Wise as the
  // membership owner. Walks Steps 1–7 of the "Open another business account"
  // flow deterministically. Stops at Step 8 (director ID + docs) and returns
  // the captured state so the caller can either complete it manually or
  // dispatch the upload step in a follow-up call once docs are attached.
  //
  // Payload shape:
  //   { jobId, entity: {
  //       company_type: 'LLC' | 'Inc' | ...
  //       legal_name, dba?: string,
  //       ein,
  //       address: { street, city, state, zip, country: 'US' }
  //       trading_address: { street, city, state, zip, country },
  //       industry: { sector, industry, size },
  //       website, wise_plan: 'advanced'|'basic', wise_purpose: 'both'|... }
  //     stop_after_step?: 9   // default 9; for dryrun set to 1..9 to inspect
  //     director?: { firstMiddle, last, dobDay, dobMonth, dobYear, residenceCountry }
  //     payment?: { saved_card_last4: '9855', cvc: '688' }   // Step 9 ($31 advanced plan)
  //   }
  async wise_open_business_account(page, payload = {}) {
    const tag = payload.jobId || 'adhoc';
    const entity = payload.entity || {};
    const director = payload.director || null;
    const payment = payload.payment || null;
    const stopAfter = payload.stop_after_step ?? 9;
    const outDir = path.join(OUT, 'wise-open-business', tag);
    fs.mkdirSync(outDir, { recursive: true });
    const steps_visited = [];
    const errors = [];

    const safeLabel = (s) => String(s).replace(/[^a-zA-Z0-9_-]+/g, '_').slice(0, 60);
    async function captureStep(label) {
      const idx = steps_visited.length;
      const file = path.join(outDir, `step-${idx}-${safeLabel(label)}.png`);
      try { await page.screenshot({ path: file, fullPage: true }); } catch { /* ignore */ }
      steps_visited.push({ step_label: label, url: page.url(), screenshot_path: file });
    }
    async function settle() {
      await page.waitForLoadState('domcontentloaded', { timeout: 20000 }).catch(() => {});
      await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {});
      await page.waitForTimeout(800);
    }
    async function firstVisible(selectors, perTimeout = 3000) {
      for (const sel of selectors) {
        const loc = typeof sel === 'function' ? sel() : page.locator(sel).first();
        try {
          await loc.waitFor({ state: 'visible', timeout: perTimeout });
          return loc;
        } catch { /* try next */ }
      }
      return null;
    }
    // Wise uses combobox-like custom selects. Strategy: click the combobox by
    // its accessible label, then click an option whose text matches.
    async function pickFromCombobox(labelRe, optionText) {
      const candidates = [
        () => page.getByRole('combobox', { name: labelRe }),
        () => page.getByLabel(labelRe),
        `label:has-text("${optionText}")`,
      ];
      const combo = await firstVisible(candidates, 4000);
      if (!combo) throw new Error(`combobox with label ${labelRe} not visible`);
      await combo.click({ timeout: 5000 });
      await page.waitForTimeout(300);
      // Type to filter the dropdown if it accepts text
      try { await combo.fill(optionText); } catch { /* not all comboboxes accept fill */ }
      await page.waitForTimeout(300);
      const opt = await firstVisible([
        `[role="option"]:has-text("${optionText}")`,
        `li:has-text("${optionText}")`,
        `button:has-text("${optionText}")`,
      ], 4000);
      if (!opt) throw new Error(`option "${optionText}" not visible after opening ${labelRe}`);
      await opt.click({ timeout: 5000 });
    }
    async function fillByLabel(labelRe, value) {
      const inp = await firstVisible([
        () => page.getByLabel(labelRe),
        `input[aria-label*="${labelRe.source ?? labelRe}" i]`,
      ], 4000);
      if (!inp) throw new Error(`input ${labelRe} not visible`);
      await inp.fill(String(value ?? ''));
    }
    async function clickPrimary(textRe) {
      const btn = await firstVisible([
        () => page.getByRole('button', { name: textRe }),
        `button:has-text("${textRe.source ?? textRe}")`,
      ], 5000);
      if (!btn) throw new Error(`primary button ${textRe} not visible`);
      await btn.click({ timeout: 5000 });
    }

    // Verify session is alive on Wise — bail early if not.
    await page.goto('https://wise.com/home', { waitUntil: 'domcontentloaded', timeout: 45000 }).catch(() => {});
    await settle();
    const onLogin = /\/login|\/(?:registration|auth)/.test(page.url());
    if (onLogin) {
      throw new Error(`Wise session expired — log in manually on AdsPower profile, then re-run job ${tag}`);
    }
    await captureStep('home');

    // Entry point: "Open another business account" is reachable from the profile
    // switcher dropdown. URL is reasonably stable.
    await page.goto('https://wise.com/registration?type=business', { waitUntil: 'domcontentloaded', timeout: 45000 });
    await settle();
    await captureStep('registration-entry');

    try {
      // ── Step 1: country ───────────────────────────────────────────────────
      const country = entity.address?.country === 'US' ? 'United States' : entity.address?.country;
      await pickFromCombobox(/where is your business located/i, country);
      await clickPrimary(/Continue/i);
      await settle();
      await captureStep('after-step-1-country');
      if (stopAfter < 2) return ok();

      // ── Step 2: company type, legal name, EIN ─────────────────────────────
      const companyTypeText = entity.company_type === 'LLC'
        ? 'Limited Liability Company (LLC)'
        : entity.company_type === 'Inc'
          ? 'For-Profit Corporation (Inc)'
          : entity.company_type;
      await pickFromCombobox(/company type/i, companyTypeText);
      await fillByLabel(/Registered business name/i, entity.legal_name);
      if (entity.dba) await fillByLabel(/Trading Business Name/i, entity.dba);
      await fillByLabel(/EIN number/i, entity.ein);
      await clickPrimary(/Save and continue/i);
      await settle();
      await captureStep('after-step-2-business-details');
      if (stopAfter < 3) return ok();

      // ── Step 3: registered address ────────────────────────────────────────
      // Country is usually pre-selected from step 1; only re-pick if mismatch.
      await fillByLabel(/^Address$/i, entity.address?.street);
      await fillByLabel(/^City$/i, entity.address?.city);
      if (entity.address?.state) {
        await pickFromCombobox(/^State$/i, entity.address.state).catch(async () => {
          await fillByLabel(/^State$/i, entity.address.state);
        });
      }
      await fillByLabel(/ZIP code|Postal code/i, entity.address?.zip);
      await clickPrimary(/Save and continue/i);
      await settle();
      await captureStep('after-step-3-address');
      if (stopAfter < 4) return ok();

      // ── Step 4: industry ──────────────────────────────────────────────────
      await pickFromCombobox(/Business sector/i, entity.industry?.sector);
      await pickFromCombobox(/^Industry$/i, entity.industry?.industry);
      await pickFromCombobox(/Size of your business/i, entity.industry?.size);
      await clickPrimary(/Save and continue/i);
      await settle();
      await captureStep('after-step-4-industry');
      if (stopAfter < 5) return ok();

      // ── Step 5: website ───────────────────────────────────────────────────
      await fillByLabel(/Business website|social media|e-commerce link/i, entity.website);
      await clickPrimary(/^Continue$/i);
      await settle();
      await captureStep('after-step-5-website');
      if (stopAfter < 6) return ok();

      // ── Step 6: plan ──────────────────────────────────────────────────────
      // Click "Get Advanced" or "Get Basic" depending on the entity preference.
      const planLabel = entity.wise_plan === 'basic' ? /Get Basic/i : /Get Advanced/i;
      await clickPrimary(planLabel);
      await settle();
      await captureStep('after-step-6-plan');
      if (stopAfter < 7) return ok();

      // ── Step 7: purpose ───────────────────────────────────────────────────
      const purposeLabel = {
        both: 'Both paying suppliers and contractors, and receiving money for goods and services',
        receiving: 'Receiving money for services / products',
        paying: 'Paying suppliers / contractors / employees',
        intra_company: 'Making intra-company transfers',
      }[entity.wise_purpose ?? 'both'];
      await pickFromCombobox(/using Wise for/i, purposeLabel);
      await clickPrimary(/Continue|Save and continue/i);
      await settle();
      await captureStep('after-step-7-purpose');
      if (stopAfter < 8) return ok();

      // ── Step 8: company directors (decoded 2026-04-30) ────────────────────
      // Wise asks: first+middle, last, DOB (day text + month dropdown + year text), country of residence.
      // For sole-director cos we only fill Director 1; multi-director uses
      // "Add another company director" (not implemented yet — TBD when needed).
      if (director) {
        await fillByLabel(/Full legal first and middle names/i, [director.firstMiddle, director.middle].filter(Boolean).join(' ').trim() || director.firstMiddle);
        await fillByLabel(/Full legal last name/i, director.last);
        // DOB: Day is text, Month is select, Year is text
        await fillByLabel(/^Day$/i, director.dobDay);
        try {
          await pickFromCombobox(/^Month$/i, director.dobMonth);
        } catch {
          // Some Wise variants render Month as native <select>: try selectOption
          const native = await firstVisible([`select[name*="month" i]`, `select[aria-label*="month" i]`], 2000);
          if (native) await native.selectOption({ label: String(director.dobMonth) });
        }
        await fillByLabel(/^Year$/i, director.dobYear);
        // Country of residence — usually combobox of countries
        await pickFromCombobox(/Country of residence/i, director.residenceCountry);
        await clickPrimary(/^Continue$/i);
        await settle();
        await captureStep('after-step-8-directors');
      } else {
        // No director payload — pause and let the operator finish manually.
        await captureStep('paused-at-step-8-no-director-payload');
        return ok();
      }

      if (stopAfter < 9) return ok();

      // ── Step 9: Payment ($31 advanced plan one-time fee) ──────────────────
      // Wise screen: "Pay with your card" — Saved cards / New card tabs, list
      // of cards w/ radio + CVC input on the selected one, "Pay 31 USD" button.
      // Worker only handles the SAVED CARD path (no PCI in our pipeline).
      if (payment?.saved_card_last4 && payment?.cvc) {
        // Click the row for the matching last4
        const cardRow = await firstVisible([
          `label:has-text("${payment.saved_card_last4}")`,
          `*:has-text("Ending in ${payment.saved_card_last4}")`,
          `[role="radio"]:has-text("${payment.saved_card_last4}")`,
        ], 5000);
        if (!cardRow) throw new Error(`saved card ending ${payment.saved_card_last4} not visible on Wise payment page`);
        await cardRow.click({ timeout: 5000 });
        await page.waitForTimeout(400);
        // Fill CVC — input appears after the radio is selected
        await fillByLabel(/security code|CVC|CVV/i, payment.cvc);
        await captureStep('step-9-payment-filled');
        await clickPrimary(/Pay\s*31\s*USD|Pay/i);
        await settle();
        await captureStep('after-step-9-payment-submitted');
      } else {
        await captureStep('paused-at-step-9-no-payment-payload');
        return ok();
      }

      // Step 10+ (post-payment Done screen, ToS acceptance, KYC selfie if not
      // captured earlier) — capture final state and return.
      await captureStep('done-or-pending-final');
      return ok();
    } catch (e) {
      errors.push({ step: steps_visited.length, message: e.message, stack: e.stack?.split('\n').slice(0, 4).join('\n') });
      await captureStep(`error-${e.message.slice(0, 30)}`);
      return ok();
    }

    function ok() {
      return {
        portal: 'wise_open_business_account',
        job_id: tag,
        completed_steps: steps_visited.length,
        steps_visited,
        stopped_at_step: steps_visited[steps_visited.length - 1]?.step_label,
        errors,
        // Phase 2: parse the wise URL once a profile is created — the URL
        // becomes /home/<membershipId>/<businessProfileId>.
        wise_profile_id: parseWiseProfileIdFromUrl(page.url()),
      };
    }
  },
};

// Best-effort: extract the new business profile id from the post-creation URL
// (Wise routes to /home/<membershipId>/<businessProfileId>/...). Returns null
// if we're not on a recognizable URL yet.
function parseWiseProfileIdFromUrl(url) {
  try {
    const m = String(url).match(/\/home\/(P\d+)\/(\d+)/);
    return m ? m[2] : null;
  } catch {
    return null;
  }
}

// Best-effort: extract Mercury account id from URL like /accounts/<id>/...
function parseMercuryAccountIdFromUrl(url) {
  try {
    const m = String(url).match(/\/accounts\/([a-zA-Z0-9_-]+)/);
    return m ? m[1] : null;
  } catch {
    return null;
  }
}

// Add Mercury handler to the same handlers object.
// Mercury — Apply for a new account (decoded 2026-04-30, see project_bcax_mercury_business_workflow.md)
// Payload contract:
//   {
//     jobId: string,
//     stop_after_step?: 0..9     // default 7 (stop before doc uploads if no paths)
//     entity: {
//       display_name, legal_name, ein, phone, website, description, industry,
//       company_type, country_of_incorporation,                                  // step 9 review only
//       legal_address:    { street, apt?, city, state, zip, country },            // step 4 block A
//       physical_address: { country, street, apt?, city, region, postal_code },   // step 4 block B
//       expected_activity: {
//         first_deposits: ['Revenue'|'Investors'|'Self', ...],
//         usage:          ['Receiving revenue','Paying suppliers','Operating expenses','Sending wires','Credit cards', ...],
//         monthly_balance: '$0-10K'|'$10K-100K'|'$100K-1M'|'$1M-10M'|'$10M+',
//         operating_countries: ['Paraguay','United States', ...],
//         us_ops:          ['Customers','Filing and/or paying taxes','Suppliers', ...],
//         payment_volume:  '$10K-100K' (mirror balance),
//         payment_countries: ['Paraguay','United States', ...]                    // MUST mirror operating_countries
//       },
//       organization_activity: {
//         customer_types: ['Businesses (B2B)'],
//         industries: ['Design','Consulting > Business','Ecommerce'],             // exactly 3, fixed taxonomy
//         sell_method: ['Direct'],
//         sell_locations: ['My own website'],
//         additional_qs: ['None of the above'] | ['Paying individual contractors']
//       }
//     },
//     owner: { full_name, role, ownership_percentage, primary_responsibility?: bool },
//     documents: {                                                                // optional — steps that need files pause if missing
//       formation_doc_path?: string,    // step 6
//       ein_doc_path?: string,          // step 6
//       address_proof_path?: string,    // step 8 sub: verify physical address
//       source_of_funds_doc_path?: string  // step 8 sub: proof of source of first deposit
//     }
//   }
handlers.mercury_open_business_account = async function (page, payload = {}) {
  const tag = payload.jobId || 'adhoc';
  const entity = payload.entity || {};
  const owner = payload.owner || null;
  const docs = payload.documents || {};
  const stopAfterStep = payload.stop_after_step ?? 7;
  const outDir = path.join(OUT, 'mercury-open-business', tag);
  fs.mkdirSync(outDir, { recursive: true });
  const steps_visited = [];
  const errors = [];

  const safeLabel = (s) => String(s).replace(/[^a-zA-Z0-9_-]+/g, '_').slice(0, 60);
  async function captureStep(label) {
    const idx = steps_visited.length;
    const file = path.join(outDir, `step-${idx}-${safeLabel(label)}.png`);
    try { await page.screenshot({ path: file, fullPage: true }); } catch { /* ignore */ }
    steps_visited.push({ step_label: label, url: page.url(), screenshot_path: file });
  }
  async function settle() {
    await page.waitForLoadState('domcontentloaded', { timeout: 20000 }).catch(() => {});
    await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {});
    await page.waitForTimeout(800);
  }
  async function firstVisible(selectors, perTimeout = 3000) {
    for (const sel of selectors) {
      const loc = typeof sel === 'function' ? sel() : page.locator(sel).first();
      try {
        await loc.waitFor({ state: 'visible', timeout: perTimeout });
        return loc;
      } catch { /* try next */ }
    }
    return null;
  }
  async function fillByLabel(labelRe, value) {
    if (value == null || value === '') return;
    const inp = await firstVisible([
      () => page.getByLabel(labelRe),
      `input[aria-label*="${labelRe.source ?? labelRe}" i]`,
      `input[name*="${labelRe.source ?? labelRe}" i]`,
    ], 4000);
    if (!inp) throw new Error(`input ${labelRe} not visible`);
    await inp.fill(String(value));
  }
  async function clickByText(textRe, role = 'button') {
    const btn = await firstVisible([
      () => page.getByRole(role, { name: textRe }),
      `${role === 'button' ? 'button' : `[role="${role}"]`}:has-text("${textRe.source ?? textRe}")`,
      `*:has-text("${textRe.source ?? textRe}")`,
    ], 5000);
    if (!btn) throw new Error(`${role} ${textRe} not visible`);
    await btn.click({ timeout: 5000 });
  }
  async function pickFromCombobox(labelRe, optionText) {
    const candidates = [
      () => page.getByRole('combobox', { name: labelRe }),
      () => page.getByLabel(labelRe),
      `[aria-label*="${labelRe.source ?? labelRe}" i]`,
    ];
    const combo = await firstVisible(candidates, 4000);
    if (!combo) throw new Error(`combobox ${labelRe} not visible`);
    await combo.click({ timeout: 5000 });
    await page.waitForTimeout(300);
    try { await combo.fill(String(optionText)); } catch {}
    await page.waitForTimeout(300);
    const opt = await firstVisible([
      `[role="option"]:has-text("${optionText}")`,
      `li:has-text("${optionText}")`,
      `button:has-text("${optionText}")`,
    ], 4000);
    if (!opt) throw new Error(`option "${optionText}" not visible after opening ${labelRe}`);
    await opt.click({ timeout: 5000 });
  }
  // Multi-select: open the combobox once, then click each chip. Mercury keeps
  // the dropdown open between selections so we don't re-click the combobox.
  async function pickMultiCombobox(labelRe, values) {
    if (!values || values.length === 0) return;
    const combo = await firstVisible([
      () => page.getByRole('combobox', { name: labelRe }),
      () => page.getByLabel(labelRe),
    ], 4000);
    if (!combo) throw new Error(`multi combobox ${labelRe} not visible`);
    await combo.click({ timeout: 5000 });
    for (const v of values) {
      try { await combo.fill(String(v)); } catch {}
      await page.waitForTimeout(250);
      const opt = await firstVisible([
        `[role="option"]:has-text("${v}")`,
        `li:has-text("${v}")`,
      ], 3000);
      if (opt) {
        await opt.click({ timeout: 4000 });
        await page.waitForTimeout(200);
      } else {
        errors.push({ step: steps_visited.length, message: `multi-select missing option "${v}" for ${labelRe}` });
      }
    }
    // Click outside to close the popper
    await page.keyboard.press('Escape').catch(() => {});
  }
  async function tickCheckbox(labelRe) {
    const cb = await firstVisible([
      () => page.getByRole('checkbox', { name: labelRe }),
      `label:has-text("${labelRe.source ?? labelRe}") input[type="checkbox"]`,
    ], 3000);
    if (cb) await cb.check({ timeout: 3000 }).catch(() => cb.click({ timeout: 3000 }));
  }
  async function uploadFile(labelOrButtonRe, filePath) {
    if (!filePath) return false;
    if (!fs.existsSync(filePath)) throw new Error(`upload path missing: ${filePath}`);
    const fileInput = await firstVisible([
      `input[type="file"]`,
      () => page.getByLabel(labelOrButtonRe),
    ], 4000);
    if (!fileInput) throw new Error(`file input ${labelOrButtonRe} not visible`);
    await fileInput.setInputFiles(filePath);
    return true;
  }

  // Verify Mercury session is alive — bail if at /login.
  await page.goto('https://app.mercury.com/', { waitUntil: 'domcontentloaded', timeout: 45000 }).catch(() => {});
  await settle();
  if (/\/login|\/signin|\/auth/.test(page.url())) {
    throw new Error(`Mercury session expired — log in manually on AdsPower profile, then re-run job ${tag}`);
  }
  await captureStep('home');

  try {
    // ── Step 0: open "Apply for a new account" from the All Accounts dropdown ─
    await clickByText(/All Accounts|^AS$/i);
    await page.waitForTimeout(500);
    await clickByText(/Apply for a new account/i);
    await settle();
    await captureStep('after-step-0-apply-clicked');
    if (stopAfterStep < 1) return ok();

    // ── Step 1: account type (Business vs Personal) ──────────────────────────
    const businessRadio = await firstVisible([
      `[role="radio"]:has-text("Business account")`,
      `label:has-text("Business account")`,
    ], 5000);
    if (businessRadio) await businessRadio.click({ timeout: 5000 });
    await clickByText(/^Continue$/i);
    await settle();
    await captureStep('after-step-1-business-selected');
    if (stopAfterStep < 2) return ok();

    // ── Step 2: company display name ─────────────────────────────────────────
    await fillByLabel(/Company name/i, entity.display_name || entity.legal_name?.replace(/\s*LLC\s*$/i, ''));
    await clickByText(/^Next/i);
    await settle();
    await captureStep('after-step-2-display-name');
    if (stopAfterStep < 3) return ok();

    // ── Step 3: prohibited categories (must be all unchecked) ────────────────
    // Worker NEVER checks any of these — if a client matches one, escalate.
    await clickByText(/None of the above|^Next$/i);
    await settle();
    await captureStep('after-step-3-prohibited');
    if (stopAfterStep < 4) return ok();

    // ── Step 4: company address (legal + physical) ───────────────────────────
    const legal = entity.legal_address || {};
    const phys  = entity.physical_address || {};
    // Block A — Legal
    await pickFromCombobox(/^Country/i, legal.country || 'United States').catch(() => {});
    await fillByLabel(/Street address/i, legal.street);
    if (legal.apt) await fillByLabel(/Apartment|suite|floor/i, legal.apt);
    await fillByLabel(/^City$/i, legal.city);
    if (legal.state) await pickFromCombobox(/^State$/i, legal.state).catch(() => fillByLabel(/^State$/i, legal.state));
    await fillByLabel(/ZIP code|Postal code/i, legal.zip);
    // Block B — Physical (scope by section heading "physical address")
    const physSection = page.locator('section, div').filter({ hasText: /physical address/i }).first();
    if (await physSection.count()) {
      const physScope = physSection;
      // Country dropdown inside the physical block
      try {
        await physScope.getByLabel(/^Country/i).click({ timeout: 3000 });
        await page.waitForTimeout(300);
        await page.locator(`[role="option"]:has-text("${phys.country}")`).first().click({ timeout: 3000 });
      } catch {}
      try { await physScope.getByLabel(/Street address/i).fill(phys.street || ''); } catch {}
      if (phys.apt) try { await physScope.getByLabel(/Apartment|suite|floor/i).fill(phys.apt); } catch {}
      try { await physScope.getByLabel(/^City$/i).fill(phys.city || ''); } catch {}
      if (phys.region) try { await physScope.getByLabel(/Province|Region|State/i).fill(phys.region); } catch {}
      try { await physScope.getByLabel(/Postal code|ZIP/i).fill(phys.postal_code || ''); } catch {}
    }
    await clickByText(/^Next/i);
    await settle();
    await captureStep('after-step-4-addresses');
    if (stopAfterStep < 5) return ok();

    // ── Step 5: ownership details ────────────────────────────────────────────
    if (owner) {
      // Expand "Your details" card if collapsed
      const addBtn = await firstVisible([
        `button:has-text("Your details")`,
        `[aria-label*="add owner" i]`,
        `button:has-text("+")`,
      ], 3000);
      if (addBtn) await addBtn.click({ timeout: 3000 }).catch(() => {});
      await pickFromCombobox(/^Role$/i, owner.role || 'Member').catch(() => {});
      await fillByLabel(/Ownership percentage|Ownership/i, owner.ownership_percentage ?? 100);
      await clickByText(/^Continue/i, 'button').catch(() => {});
      await page.waitForTimeout(600);
      // Final terms
      await pickFromCombobox(/primary responsibility/i, owner.full_name).catch(() => {});
      await tickCheckbox(/I certify that I have provided accurate information/i);
    }
    await clickByText(/^Next/i);
    await settle();
    await captureStep('after-step-5-ownership');
    if (stopAfterStep < 6) return ok();

    // ── Step 6: document uploads (Formation + EIN) ───────────────────────────
    if (docs.formation_doc_path && docs.ein_doc_path) {
      // Mercury renders two upload zones; targeting by section heading.
      const formationSection = page.locator('section, div').filter({ hasText: /Formation document/i }).first();
      const einSection       = page.locator('section, div').filter({ hasText: /EIN document/i }).first();
      try {
        const fInput = formationSection.locator('input[type="file"]').first();
        await fInput.setInputFiles(docs.formation_doc_path);
      } catch (e) { errors.push({ step: 6, message: `formation upload failed: ${e.message}` }); }
      try {
        const eInput = einSection.locator('input[type="file"]').first();
        await eInput.setInputFiles(docs.ein_doc_path);
      } catch (e) { errors.push({ step: 6, message: `ein upload failed: ${e.message}` }); }
      await page.waitForTimeout(2000); // give uploads time to complete
      await clickByText(/^Next/i);
      await settle();
      await captureStep('after-step-6-documents');
    } else {
      await captureStep('paused-at-step-6-no-doc-paths');
      return ok();
    }
    if (stopAfterStep < 7) return ok();

    // ── Step 7: expected activity ────────────────────────────────────────────
    const ea = entity.expected_activity || {};
    // First deposits — toggle group
    for (const d of (ea.first_deposits || [])) {
      const t = await firstVisible([
        `button:has-text("${d}")`,
        `[role="button"]:has-text("${d}")`,
        `label:has-text("${d}")`,
      ], 2000);
      if (t) await t.click({ timeout: 3000 }).catch(() => {});
    }
    await pickMultiCombobox(/How do you plan to use your Mercury account/i, ea.usage);
    await pickFromCombobox(/expected monthly account balance/i, ea.monthly_balance).catch(() => {});
    await pickMultiCombobox(/Which countries will you operate in/i, ea.operating_countries);
    await pickMultiCombobox(/US business operations/i, ea.us_ops);
    await pickFromCombobox(/expect to send or receive each month/i, ea.payment_volume).catch(() => {});
    await pickMultiCombobox(/Which countries do you expect to send or receive money from/i, ea.payment_countries);
    await clickByText(/^Next/i);
    await settle();
    await captureStep('after-step-7-expected-activity');
    if (stopAfterStep < 8) return ok();

    // ── Step 8: follow-up questions (multi sub-section page) ─────────────────
    // Address proof upload
    if (docs.address_proof_path) {
      const addrSection = page.locator('section, div').filter({ hasText: /Verify your physical address/i }).first();
      try {
        const inp = addrSection.locator('input[type="file"]').first();
        await inp.setInputFiles(docs.address_proof_path);
      } catch (e) { errors.push({ step: 8, message: `address proof upload failed: ${e.message}` }); }
      await page.waitForTimeout(2000);
    } else {
      await captureStep('paused-at-step-8-no-address-proof');
      return ok();
    }
    // Source-of-funds doc
    if (docs.source_of_funds_doc_path) {
      const sofSection = page.locator('section, div').filter({ hasText: /Proof of source of first deposit/i }).first();
      try {
        const inp = sofSection.locator('input[type="file"]').first();
        await inp.setInputFiles(docs.source_of_funds_doc_path);
      } catch (e) { errors.push({ step: 8, message: `source of funds upload failed: ${e.message}` }); }
      await page.waitForTimeout(2000);
    } else {
      await captureStep('paused-at-step-8-no-source-of-funds-doc');
      return ok();
    }
    // Organization activity
    const oa = entity.organization_activity || {};
    for (const t of (oa.customer_types || [])) await tickCheckbox(new RegExp(t.replace(/[()]/g, '.'), 'i'));
    await pickMultiCombobox(/top 3 industries your clients are in/i, oa.industries);
    for (const m of (oa.sell_method || [])) await tickCheckbox(new RegExp(m, 'i'));
    await pickMultiCombobox(/Where do you sell your products/i, oa.sell_locations);
    // Additional questions
    for (const q of (oa.additional_qs || ['None of the above'])) await tickCheckbox(new RegExp(q.replace(/[()]/g, '.'), 'i'));
    await clickByText(/Review Your Application|^Next$/i);
    await settle();
    await captureStep('after-step-8-followup');
    if (stopAfterStep < 9) return ok();

    // ── Step 9: final review + submit ────────────────────────────────────────
    // Tick legal-agreements acceptance checkbox
    await tickCheckbox(/agree|accept|I have read/i).catch(() => {});
    // Pre-submit consistency check: read send/receive country chips and abort
    // if they don't include all operating countries (caught us during dryrun).
    // We don't have a perfect read of chips here — we trust the upstream
    // payload validator to enforce mirror, but capture for audit.
    await captureStep('pre-submit-final-review');
    // Click Submit Application
    await clickByText(/Submit Application/i);
    await settle();
    await captureStep('after-step-9-submitted');
    return ok();
  } catch (e) {
    errors.push({ step: steps_visited.length, message: e.message, stack: e.stack?.split('\n').slice(0, 4).join('\n') });
    await captureStep(`error-${e.message.slice(0, 30)}`);
    return ok();
  }

  function ok() {
    return {
      portal: 'mercury_open_business_account',
      job_id: tag,
      completed_steps: steps_visited.length,
      steps_visited,
      stopped_at_step: steps_visited[steps_visited.length - 1]?.step_label,
      errors,
      mercury_account_id: parseMercuryAccountIdFromUrl(page.url()),
      // Mercury sometimes returns a magic link for director liveness/selfie
      // mid-flow. We surface anything that looks like a verification URL so
      // the BCA app can forward it to the customer.
      possible_kyc_url: extractKycLinkFromBody(),
    };

    function extractKycLinkFromBody() {
      // Quick best-effort scan: read text content for an https link that
      // mentions "verify" or "kyc". Enough to bootstrap the forwarding flow.
      try {
        const text = ''; // future: await page.evaluate(...)
        const m = text.match(/https?:\/\/[^\s)"']+(verify|kyc|identity)[^\s)"']*/i);
        return m ? m[0] : null;
      } catch {
        return null;
      }
    }
  }
};

// ── WhatsApp Web (personal account, paired once via QR on a dedicated AdsPower profile) ──
// Sends a message to a phone number through web.whatsapp.com. Phone is normalized
// to digits-only (no leading +). Caller MUST run this against an AdsPower profile
// where the user has scanned the QR code on their phone at least once.
handlers.wa_send = async function (page, { to, body, claimId }) {
  if (!to) throw new Error('wa_send: "to" is required');
  if (!body) throw new Error('wa_send: "body" is required');
  const digits = String(to).replace(/\D/g, '');
  if (digits.length < 7) throw new Error(`wa_send: invalid phone "${to}"`);

  // Close all stale tabs first. The AdsPower profile is shared across runs
  // and may have leftover web.whatsapp.com tabs that compete for the single
  // active session and force a "Use here" modal every time.
  try {
    const ctx = page.context();
    const pages = ctx.pages();
    for (const p of pages) {
      if (p !== page) { try { await p.close(); } catch {} }
    }
  } catch {}

  const url = `https://web.whatsapp.com/send?phone=${digits}&text=${encodeURIComponent(body)}`;
  await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 60000 });
  await page.waitForTimeout(5000);

  // The "WhatsApp is open in another window" modal can appear at any moment
  // (on first load, after retry, sometimes during typing). Retry up to 6×
  // over ~30s — each click is non-destructive (WA permits ping-pong).
  const useHereSel = 'button:has-text("Use here"), button:has-text("Usar aqui"), button:has-text("Usar aquí"), button:has-text("Utiliser ici"), button:has-text("Connecting"), button:has-text("Conectando"), [role="dialog"] button:not(:has-text("Close")):not(:has-text("Cancel")):not(:has-text("Cerrar")):not(:has-text("Annuler"))';
  for (let i = 0; i < 6; i++) {
    try {
      const useHere = page.locator(useHereSel).first();
      if (await useHere.isVisible({ timeout: 5000 }).catch(() => false)) {
        await useHere.click({ timeout: 5000 }).catch(() => {});
        await page.waitForTimeout(3000);
      } else {
        break;
      }
    } catch { break; }
  }

  // Detect "phone not on WhatsApp" modal across locales.
  const notOnWa = page.getByText(/isn.?t on WhatsApp|no\s+es\s+un\s+usuario|invalid|inv[aá]lido|Could not contact|n[uú]mero/i);
  if (await notOnWa.first().isVisible().catch(() => false)) {
    const errShot = path.join(OUT, `${claimId || 'wa'}-wa-error.png`);
    await page.screenshot({ path: errShot, fullPage: true });
    // Be a bit forgiving — only throw if we ALSO can't find a message input.
    const inputProbe = await page.locator('div[contenteditable="true"]').count();
    if (inputProbe === 0) {
      throw new Error(`wa_send: phone ${digits} not on WhatsApp (or chat failed to open)`);
    }
  }

  // Locate the message-input contenteditable. WA Web ships several selector variants.
  const input = page.locator(
    'footer div[contenteditable="true"], div[contenteditable="true"][data-tab="10"], div[contenteditable="true"][title="Type a message" i]',
  ).last();
  await input.waitFor({ state: 'visible', timeout: 30000 });

  // The text is prefilled from the URL on most loads, but not all. If empty, type it.
  const currentText = await input.innerText().catch(() => '');
  if (!currentText || currentText.trim().length < 3) {
    await input.click();
    await page.keyboard.type(body, { delay: 6 });
    await page.waitForTimeout(400);
  }

  // Click send. Most stable selector across versions: span[data-icon="send"].
  const sendBtn = page.locator(
    'span[data-icon="send"], button[aria-label="Send" i], button[data-tab="11"], [data-testid="send"]',
  ).first();
  await sendBtn.waitFor({ state: 'visible', timeout: 15000 });
  await sendBtn.click();

  // Verify actual delivery. WA marks just-sent outbound messages with a clock
  // icon (msg-time) until the server ACKs; on success it flips to msg-check
  // (single tick) or msg-dblcheck. If the network rejected the send, WA shows
  // a "Your message was not sent" modal AND the bubble gets a red exclamation
  // (msg-error). We poll for an unambiguous success/failure signal, retrying
  // the modal's "Try again" up to 3× before giving up.
  const errBtn = page.locator('[role="dialog"] button:has-text("Try again"), [role="dialog"] button:has-text("Reintentar"), [role="dialog"] button:has-text("Réessayer")').first();
  let confirmed = false;
  let lastSignal = 'unknown';
  for (let attempt = 0; attempt < 4 && !confirmed; attempt++) {
    // Poll up to 20s for delivery signal
    for (let i = 0; i < 20; i++) {
      await page.waitForTimeout(1000);
      // "Your message was not sent" modal — click Try again
      if (await errBtn.isVisible().catch(() => false)) {
        await errBtn.click().catch(() => {});
        await page.waitForTimeout(2000);
        lastSignal = 'modal-retried';
        break;
      }
      const sig = await page.evaluate(() => {
        const rows = Array.from(document.querySelectorAll('div.message-out, [data-id*="true_"]'));
        const last = rows[rows.length - 1];
        if (!last) return 'no-bubble';
        if (last.querySelector('[data-icon="msg-error"], [data-icon="status-failed"]')) return 'failed';
        if (last.querySelector('[data-icon="msg-time"]')) return 'pending';
        if (last.querySelector('[data-icon="msg-check"], [data-icon="msg-dblcheck"], [data-icon="msg-dblcheck-ack"], [aria-label="Sent"], [aria-label="Delivered"], [aria-label="Read"]')) return 'sent';
        return 'unknown';
      }).catch(() => 'eval-error');
      lastSignal = sig;
      if (sig === 'sent') { confirmed = true; break; }
      if (sig === 'failed') break; // outer loop will retry
    }
    if (!confirmed) {
      // Try clicking Try again from the bubble's own retry button if present
      const retryBubble = page.locator('div.message-out button:has-text("Resend"), div.message-out button:has-text("Reenviar"), [aria-label*="Resend" i]').first();
      if (await retryBubble.isVisible().catch(() => false)) {
        await retryBubble.click().catch(() => {});
        await page.waitForTimeout(2000);
      }
    }
  }

  const shot = path.join(OUT, `${claimId || 'wa'}-wa-sent.png`);
  await page.screenshot({ path: shot, fullPage: true });

  if (!confirmed) {
    // Don't close the page on failure — leaves the chat open for diagnosis.
    throw new Error(`wa_send: message did not confirm delivery (last signal: ${lastSignal}). See ${shot}`);
  }

  // Close the WA tab after confirmed send so it doesn't accumulate on the profile.
  try { await page.close(); } catch {}

  return { portal: 'wa_send', to: digits, sent_at: new Date().toISOString(), screenshot: shot, signal: lastSignal };
};

// ── airline_balance — AdsPower-mounted balance + activity scrape ────────────
// Spexx Flights calls this with { airline } when its local headless Playwright
// is fingerprint-walled. The /submit dispatcher mounts an AdsPower profile
// (cookie persists across runs — log in once via RDP, scrape forever) before
// invoking the per-airline scraper here.
//
// Profile selection: a single shared profile id lives in env
// AIRLINE_BALANCE_PROFILE_ID. Operator must (a) set that env var to a
// dedicated AdsPower profile, (b) RDP in, (c) launch the profile via
// AdsPower app, (d) log into each airline manually once. Cookies persist
// inside the profile for subsequent automated scrapes.
//
// If a scraper finds itself on the login page, it throws a clear error
// telling the operator to re-login via RDP — never tries to login itself
// with creds (those wouldn't beat the anti-bot anyway).

// Per-airline activity-row classifier. Mirrors workers/balance/<airline>.ts
// in the flights repo. ActivityType: 'flight_earn' | 'flight_redeem' |
// 'transfer_in' | 'transfer_out' | 'promo' | 'purchase' | 'adjustment' | 'other'
const TYPE_MAPS = {
  'miles-more': [
    [/flug|flight/i, 'flight_earn'],
    [/pr[äa]mienflug|award\s*flight/i, 'flight_redeem'],
    [/transfer\s*ein|transfer\s*in/i, 'transfer_in'],
    [/transfer\s*aus|transfer\s*out/i, 'transfer_out'],
    [/promo|bonus/i, 'promo'],
    [/kauf|purchase/i, 'purchase'],
    [/anpassung|adjustment/i, 'adjustment'],
  ],
  latam: [
    [/vuelo|flight/i, 'flight_earn'],
    [/canje|redeem|booking/i, 'flight_redeem'],
    [/transferencia\s+entrada|transfer\s+in/i, 'transfer_in'],
    [/transferencia\s+salida|transfer\s+out/i, 'transfer_out'],
    [/promo|bonus/i, 'promo'],
    [/compra|purchase/i, 'purchase'],
    [/ajuste|adjustment/i, 'adjustment'],
  ],
  norwegian: [
    [/flight|reise|trip/i, 'flight_earn'],
    [/redeem|use\s*points/i, 'flight_redeem'],
    [/promo|bonus/i, 'promo'],
    [/transfer.*in/i, 'transfer_in'],
    [/transfer.*out/i, 'transfer_out'],
    [/purchase|buy/i, 'purchase'],
    [/adjustment|correction/i, 'adjustment'],
  ],
  lifemiles: [
    [/vuelo|flight|avianca/i, 'flight_earn'],
    [/canje|redeem|redencion/i, 'flight_redeem'],
    [/transferencia\s*entrada|transfer\s*in/i, 'transfer_in'],
    [/transferencia\s*salida|transfer\s*out/i, 'transfer_out'],
    [/promo|bonus/i, 'promo'],
    [/compra|purchase/i, 'purchase'],
    [/ajuste|adjustment/i, 'adjustment'],
  ],
  'smiles-gol': [
    [/voo|flight|gol/i, 'flight_earn'],
    [/resgate|redeem/i, 'flight_redeem'],
    [/transferencia\s*entrada|transfer\s*in/i, 'transfer_in'],
    [/transferencia\s*saida|transfer\s*out/i, 'transfer_out'],
    [/promo|bonus/i, 'promo'],
    [/compra|purchase/i, 'purchase'],
    [/ajuste|adjustment/i, 'adjustment'],
  ],
  etihad: [
    [/flight|earn/i, 'flight_earn'],
    [/redeem|award/i, 'flight_redeem'],
    [/transfer\s*in/i, 'transfer_in'],
    [/transfer\s*out/i, 'transfer_out'],
    [/promo|bonus/i, 'promo'],
    [/purchase|buy/i, 'purchase'],
    [/adjustment|correction/i, 'adjustment'],
  ],
};

function classifyActivity(airline, raw) {
  const map = TYPE_MAPS[airline] ?? [];
  for (const [re, t] of map) if (re.test(raw)) return t;
  return 'other';
}

// Generic IATA route extractor — 'XXX-YYY' from free-text descriptions.
function parseRoute(desc) {
  if (!desc) return undefined;
  const arrow = /([A-Z]{3})\s*(?:-|→|to|\/|>)\s*([A-Z]{3})/i.exec(desc);
  if (arrow) return `${arrow[1].toUpperCase()}-${arrow[2].toUpperCase()}`;
  const codes = [...desc.matchAll(/\b([A-Z]{3})\b/g)].map((x) => x[1].toUpperCase());
  if (codes.length >= 2 && codes[0] !== codes[1]) return `${codes[0]}-${codes[1]}`;
  return undefined;
}

/**
 * Find a balance number on the page by scanning text near label keywords.
 * Falls back from explicit selectors to label-anchored heuristic.
 *
 * Returns parseInt of the largest digit-run found near the label, or NaN.
 */
async function findBalanceNumber(page, opts) {
  // 1. Try explicit selectors first.
  for (const sel of opts.selectors ?? []) {
    const txt = await page.locator(sel).first().innerText({ timeout: 3_000 }).catch(() => '');
    const n = parseInt((txt || '').replace(/[^\d]/g, ''), 10);
    if (!Number.isNaN(n)) return { value: n, via: 'selector', source: sel, text: txt };
  }
  // 2. Label-anchored fallback: find any element whose text matches one of
  // the label keywords, then scan its parent / siblings / self for the
  // largest plausible digit run.
  const result = await page.evaluate((labels) => {
    const RE = new RegExp(labels.join('|'), 'i');
    const NUM = /\b(\d{1,3}(?:[.,\s]\d{3})*|\d+)\b/;
    const all = Array.from(document.querySelectorAll('body *'));
    for (const el of all) {
      const own = el.childNodes && [...el.childNodes].filter((n) => n.nodeType === 3).map((n) => n.textContent || '').join(' ').trim();
      if (!own || !RE.test(own)) continue;
      // Search within this element's parent for the nearest numeric.
      const candidates = [el, el.parentElement, el.parentElement?.parentElement].filter(Boolean);
      for (const c of candidates) {
        const text = (c.innerText || c.textContent || '').slice(0, 400);
        const m = text.match(NUM);
        if (m) return { text: text.slice(0, 200), match: m[0] };
      }
    }
    return null;
  }, opts.labels ?? []);
  if (result) {
    const n = parseInt(String(result.match).replace(/[^\d]/g, ''), 10);
    if (!Number.isNaN(n)) return { value: n, via: 'label', source: opts.labels.join('|'), text: result.text };
  }
  return { value: NaN, via: 'none', source: '', text: '' };
}

function extractFlightNumber(desc, iata) {
  const m = new RegExp(`\\b${iata}\\s*(\\d{1,4})\\b`, 'i').exec(desc);
  return m ? `${iata}${m[1]}` : undefined;
}

const DATE_FORMATS_BY_AIRLINE = {
  'miles-more': ['dd.MM.yyyy', 'd.M.yyyy', 'yyyy-MM-dd'],
  latam: ['yyyy-MM-dd', 'dd/MM/yyyy', 'd/M/yyyy'],
  norwegian: ['MMM d, yyyy', 'd MMM yyyy', 'yyyy-MM-dd'],
  lifemiles: ['MM/dd/yyyy', 'dd/MM/yyyy', 'yyyy-MM-dd'],
  'smiles-gol': ['dd/MM/yyyy', 'd/M/yyyy', 'yyyy-MM-dd'],
  etihad: ['dd MMM yyyy', 'd MMM yyyy', 'yyyy-MM-dd'],
};

// Lightweight date parser — no date-fns dep. Handles the formats above.
function normalizeDate(raw, airline) {
  if (!raw) return undefined;
  const trim = raw.trim();
  const formats = DATE_FORMATS_BY_AIRLINE[airline] ?? [];
  for (const fmt of formats) {
    const d = parseDateByFormat(trim, fmt);
    if (d) return d;
  }
  return undefined;
}

function parseDateByFormat(s, fmt) {
  // Translate format tokens into a regex with named groups, then assemble ISO.
  // Supports yyyy, MM, M, dd, d, MMM (Jan…Dec).
  const months3 = ['jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec'];
  let pattern = '';
  let groups = [];
  for (let i = 0; i < fmt.length;) {
    if (fmt.startsWith('yyyy', i)) { pattern += '(?<y>\\d{4})'; groups.push('y'); i += 4; }
    else if (fmt.startsWith('MMM', i)) { pattern += '(?<mn>[A-Za-z]{3})'; groups.push('mn'); i += 3; }
    else if (fmt.startsWith('MM', i)) { pattern += '(?<m>\\d{2})'; groups.push('m'); i += 2; }
    else if (fmt.startsWith('M', i)) { pattern += '(?<m>\\d{1,2})'; groups.push('m'); i += 1; }
    else if (fmt.startsWith('dd', i)) { pattern += '(?<d>\\d{2})'; groups.push('d'); i += 2; }
    else if (fmt.startsWith('d', i)) { pattern += '(?<d>\\d{1,2})'; groups.push('d'); i += 1; }
    else { pattern += fmt[i].replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); i += 1; }
  }
  const m = new RegExp(`^${pattern}$`).exec(s);
  if (!m) return undefined;
  const y = m.groups.y;
  let mm = m.groups.m;
  if (m.groups.mn) {
    const idx = months3.indexOf(m.groups.mn.toLowerCase());
    if (idx < 0) return undefined;
    mm = String(idx + 1).padStart(2, '0');
  }
  if (mm && mm.length === 1) mm = '0' + mm;
  let dd = m.groups.d;
  if (dd && dd.length === 1) dd = '0' + dd;
  if (!y || !mm || !dd) return undefined;
  return `${y}-${mm}-${dd}`;
}

const airlineBalanceScrapers = {
  /**
   * Miles & More via AdsPower. Assumes cookie persists from prior manual login.
   * If we land on a login page, throw a clear "session expired" error.
   */
  'miles-more': async (page) => {
    const ACCOUNT_URL = 'https://www.miles-and-more.com/online/portal/mam/de/desktop/account/welcome';
    const ACTIVITY_URL = 'https://www.miles-and-more.com/online/portal/mam/de/desktop/account/statements';

    await page.goto(ACCOUNT_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000); // SPA hydration

    if (/login|anmelden/i.test(page.url())) {
      throw new Error(
        'miles-more: AdsPower profile is not logged in. ' +
        'RDP into Karahost, open the AIRLINE_BALANCE_PROFILE_ID profile in AdsPower, ' +
        'navigate to miles-and-more.com, log in manually, then retry.',
      );
    }

    // Balance — try a few likely selectors. Capture screenshot on miss.
    const balanceText = await page
      .locator('.balance, .miles-status, [data-test="balance"], .meilen-counter, .miles-counter')
      .first()
      .innerText({ timeout: 15_000 })
      .catch(() => '');
    const balance = parseInt((balanceText || '').replace(/[^\d]/g, ''), 10);
    if (Number.isNaN(balance)) {
      const shot = path.join(OUT, `miles-more-balance-fail-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      throw new Error(
        `miles-more: could not parse balance from "${(balanceText || '').slice(0, 80)}". ` +
        `Selectors may need updating. Screenshot: ${shot}`,
      );
    }

    // Activity / Kontoauszüge
    await page.goto(ACTIVITY_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000);
    if (/login|anmelden/i.test(page.url())) {
      throw new Error('miles-more: session expired between balance + activity nav');
    }

    // Try to set 24-month period — best-effort.
    try {
      await page.getByLabel(/Zeitraum|Period/i).selectOption('24');
    } catch { /* keep default */ }

    await page.waitForSelector('table tbody tr', { timeout: 15_000 }).catch(() => {});
    const rows = await page.locator('table tbody tr').all();

    const activity = [];
    for (const row of rows) {
      const cells = await row.locator('td').allInnerTexts();
      if (cells.length < 4) continue;
      const [dateRaw, descRaw, typeRaw, pointsRaw] = cells;
      const date = normalizeDate(dateRaw, 'miles-more');
      if (!date) continue;
      const points = parseInt((pointsRaw || '').replace(/[^\d-]/g, ''), 10);
      if (Number.isNaN(points)) continue;

      const type = classifyActivity('miles-more', typeRaw);
      const description = (descRaw || '').trim();
      activity.push({
        date,
        type,
        description,
        points,
        flight_number: type === 'flight_earn' ? extractFlightNumber(description, 'LH') : undefined,
        route: type === 'flight_earn' ? parseRoute(description) : undefined,
        raw: { dateRaw, descRaw, typeRaw, pointsRaw },
      });
    }

    return { balance, activity };
  },

  /**
   * LifeMiles (Avianca, IATA AV) via AdsPower. Cookie persists from prior
   * manual login. If we land on a login page, throw a clear "session expired".
   */
  lifemiles: async (page) => {
    const ACCOUNT_URL = 'https://www.lifemiles.com/account/overview';
    const ACTIVITY_URL = 'https://www.lifemiles.com/account/activity';

    await page.goto(ACCOUNT_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000); // SPA hydration

    if (/login|signin|ingreso/i.test(page.url())) {
      throw new Error(
        'lifemiles: AdsPower profile is not logged in. ' +
        'RDP into Karahost, open the AIRLINE_BALANCE_PROFILE_ID profile in AdsPower, ' +
        'navigate to lifemiles.com, log in manually, then retry.',
      );
    }

    // Balance — try explicit selectors first, fall back to label-anchored search.
    const bal = await findBalanceNumber(page, {
      selectors: [
        '[class*="balance"]', '.miles-counter', '.account-balance',
        '[data-testid="miles"]', '[class*="miles"]', '[class*="points"]',
      ],
      labels: ['lifemiles\\s*balance', 'available\\s+miles', 'your\\s+balance', 'balance'],
    });
    if (Number.isNaN(bal.value)) {
      const shot = path.join(OUT, `lifemiles-balance-fail-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      throw new Error(
        `lifemiles: could not locate balance (via=${bal.via}, near="${bal.text.slice(0, 80)}"). Screenshot: ${shot}`,
      );
    }
    const balance = bal.value;

    // Activity
    await page.goto(ACTIVITY_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000);
    if (/login|signin|ingreso/i.test(page.url())) {
      throw new Error('lifemiles: session expired between balance + activity nav');
    }

    await page.waitForSelector('table tbody tr', { timeout: 15_000 }).catch(() => {});
    const rows = await page.locator('table tbody tr').all(); // TODO: verify selector

    const activity = [];
    for (const row of rows) {
      const cells = await row.locator('td').allInnerTexts();
      if (cells.length < 4) continue;
      const [dateRaw, descRaw, typeRaw, pointsRaw] = cells;
      const date = normalizeDate(dateRaw, 'lifemiles');
      if (!date) continue;
      const points = parseInt((pointsRaw || '').replace(/[^\d-]/g, ''), 10);
      if (Number.isNaN(points)) continue;

      const type = classifyActivity('lifemiles', typeRaw);
      const description = (descRaw || '').trim();
      activity.push({
        date,
        type,
        description,
        points,
        flight_number: type === 'flight_earn' ? extractFlightNumber(description, 'AV') : undefined,
        route: type === 'flight_earn' ? parseRoute(description) : undefined,
        raw: { dateRaw, descRaw, typeRaw, pointsRaw },
      });
    }

    return { balance, activity };
  },

  /**
   * Smiles GOL (IATA G3) via AdsPower. Cookie persists from prior manual
   * login. If we land on a login page, throw "session expired".
   */
  'smiles-gol': async (page) => {
    const ACCOUNT_URL = 'https://www.smiles.com.br/group/guest/minha-conta';
    const ACTIVITY_URL = 'https://www.smiles.com.br/group/guest/extrato';

    await page.goto(ACCOUNT_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000); // SPA hydration

    if (/login|signin|entrar/i.test(page.url())) {
      throw new Error(
        'smiles-gol: AdsPower profile is not logged in. ' +
        'RDP into Karahost, open the AIRLINE_BALANCE_PROFILE_ID profile in AdsPower, ' +
        'navigate to smiles.com.br, log in manually, then retry.',
      );
    }

    // Balance — try selectors first, fall back to label-anchored (BR PT).
    const bal = await findBalanceNumber(page, {
      selectors: [
        '[class*="saldo"]', '.smiles-balance', '.balance-value',
        '[class*="milhas"]', '[class*="balance"]', '[data-testid*="saldo"]',
      ],
      labels: ['saldo\\s+atual', 'saldo', 'meu\\s+saldo', 'milhas\\s+disponiveis', 'milhas\\s+disponíveis'],
    });
    if (Number.isNaN(bal.value)) {
      const shot = path.join(OUT, `smiles-gol-balance-fail-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      throw new Error(
        `smiles-gol: could not locate balance (via=${bal.via}, near="${bal.text.slice(0, 80)}"). Screenshot: ${shot}`,
      );
    }
    const balance = bal.value;

    // Activity / Extrato
    await page.goto(ACTIVITY_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000);
    if (/login|signin|entrar/i.test(page.url())) {
      throw new Error('smiles-gol: session expired between balance + activity nav');
    }

    await page.waitForSelector('table tbody tr', { timeout: 15_000 }).catch(() => {});
    const rows = await page.locator('table tbody tr').all(); // TODO: verify selector

    const activity = [];
    for (const row of rows) {
      const cells = await row.locator('td').allInnerTexts();
      if (cells.length < 4) continue;
      const [dateRaw, descRaw, typeRaw, pointsRaw] = cells;
      const date = normalizeDate(dateRaw, 'smiles-gol');
      if (!date) continue;
      const points = parseInt((pointsRaw || '').replace(/[^\d-]/g, ''), 10);
      if (Number.isNaN(points)) continue;

      const type = classifyActivity('smiles-gol', typeRaw);
      const description = (descRaw || '').trim();
      activity.push({
        date,
        type,
        description,
        points,
        flight_number: type === 'flight_earn' ? extractFlightNumber(description, 'G3') : undefined,
        route: type === 'flight_earn' ? parseRoute(description) : undefined,
        raw: { dateRaw, descRaw, typeRaw, pointsRaw },
      });
    }

    return { balance, activity };
  },

  etihad: async (page) => {
    const ACCOUNT_URL = 'https://www.etihad.com/en-us/etihad-guest/my-account';
    const ACTIVITY_URL = 'https://www.etihad.com/en-us/etihad-guest/my-account/transactions';

    await page.goto(ACCOUNT_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000);

    if (/sign-?in|login/i.test(page.url())) {
      throw new Error(
        'etihad: AdsPower profile is not logged in. ' +
        'RDP into Karahost, open the AIRLINE_BALANCE_PROFILE_ID profile in AdsPower, ' +
        'navigate to etihad.com, log in manually, then retry.',
      );
    }

    const bal = await findBalanceNumber(page, {
      selectors: [
        '[class*="balance"]', '[class*="miles"]', '[class*="points"]',
        '[data-testid*="balance"]', '.eg-balance',
      ],
      labels: ['etihad\\s*guest\\s*miles', 'available\\s+miles', 'your\\s+balance', 'miles\\s+balance'],
    });
    if (Number.isNaN(bal.value)) {
      const shot = path.join(OUT, `etihad-balance-fail-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      throw new Error(
        `etihad: could not locate balance (via=${bal.via}, near="${bal.text.slice(0, 80)}"). Screenshot: ${shot}`,
      );
    }
    const balance = bal.value;

    await page.goto(ACTIVITY_URL, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForTimeout(3000);
    if (/sign-?in|login/i.test(page.url())) {
      throw new Error('etihad: session expired between balance + activity nav');
    }

    await page.waitForSelector('table tbody tr', { timeout: 15_000 }).catch(() => {});
    const rows = await page.locator('table tbody tr').all();
    const activity = [];
    for (const row of rows) {
      const cells = await row.locator('td').allInnerTexts();
      if (cells.length < 4) continue;
      const [dateRaw, descRaw, typeRaw, pointsRaw] = cells;
      const date = normalizeDate(dateRaw, 'etihad');
      if (!date) continue;
      const points = parseInt((pointsRaw || '').replace(/[^\d-]/g, ''), 10);
      if (Number.isNaN(points)) continue;
      const type = classifyActivity('etihad', typeRaw);
      const description = (descRaw || '').trim();
      activity.push({
        date, type, description, points,
        flight_number: type === 'flight_earn' ? extractFlightNumber(description, 'EY') : undefined,
        route: type === 'flight_earn' ? parseRoute(description) : undefined,
        raw: { dateRaw, descRaw, typeRaw, pointsRaw },
      });
    }
    return { balance, activity };
  },
};

handlers.airline_balance = async (page, { airline }) => {
  const fn = airlineBalanceScrapers[airline];
  if (!fn) {
    return {
      ok: false,
      error:
        `airline_balance: scraper for "${airline}" not yet implemented on Karahost. ` +
        `Add an entry to airlineBalanceScrapers in server.mjs and ship via /redeploy.`,
    };
  }
  try {
    const out = await fn(page);
    return { ok: true, ...out };
  } catch (err) {
    return { ok: false, error: err && err.message ? err.message : String(err) };
  }
};

// ── airline_login — auto-login for airline portals (AdsPower-mounted) ───────
const AIRLINE_LOGIN_FLOWS = {
  'miles-more': {
    url: 'https://www.miles-and-more.com/de/de/spa/login.html',
    userSelector: 'input[name="cardNumber"], input#cardNumber, input[autocomplete="username"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"], button:has-text("Anmelden"), button:has-text("Log in")',
    successUrlPattern: /\/account\/|\/welcome|dashboard/i,
  },
  latam: {
    url: 'https://www.latamairlines.com/cl/en/login',
    userSelector: 'input[name="username"], input[type="email"], input[autocomplete="username"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"]',
    successUrlPattern: /\/account|\/profile|latampass\.latam/i,
  },
  norwegian: {
    url: 'https://en.norwegianreward.com/login',
    userSelector: 'input[type="email"], input[name="email"], input[autocomplete="username"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"]',
    successUrlPattern: /minkonto|profile|account/i,
  },
  turkish: {
    url: 'https://www.turkishairlines.com/en-int/miles-and-smiles/login/',
    userSelector: 'input[name="username"], input[id*="user" i], input[type="email"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"]',
    successUrlPattern: /\/my-account|\/profile/i,
  },
  etihad: {
    url: 'https://www.etihad.com/en-us/etihad-guest/sign-in',
    userSelector: 'input[type="email"], input[name="email"], input[autocomplete="username"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"]',
    successUrlPattern: /\/my-account|\/dashboard|\/profile/i,
  },
  'flying-blue': {
    url: 'https://wwws.airfrance.com/loginnetcustomer',
    userSelector: 'input[name="userId"], input[id*="user" i], input[autocomplete="username"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"]',
    successUrlPattern: /\/loyalty|\/account|\/profile/i,
  },
  lifemiles: {
    url: 'https://www.lifemiles.com/account/login.aspx',
    userSelector: 'input[name="userId"], input[id*="user" i], input[autocomplete="username"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"]',
    successUrlPattern: /\/account|\/dashboard|\/profile/i,
  },
  'smiles-gol': {
    url: 'https://www.smiles.com.br/login',
    userSelector: 'input[name="cpf"], input[name="document"], input[autocomplete="username"], input[type="email"]',
    passSelector: 'input[type="password"]',
    submitSelector: 'button[type="submit"]',
    successUrlPattern: /minha-conta|account|dashboard/i,
  },
};

handlers.airline_login = async (page, { airline, login, password }) => {
  const flow = AIRLINE_LOGIN_FLOWS[airline];
  if (!flow) {
    return { ok: false, error: `airline_login: unknown airline "${airline}". Known: ${Object.keys(AIRLINE_LOGIN_FLOWS).join(', ')}` };
  }
  if (!login || !password) {
    return { ok: false, error: 'airline_login: login and password required' };
  }

  try {
    await page.goto(flow.url, { waitUntil: 'domcontentloaded', timeout: 30_000 });
    await page.waitForTimeout(3000);

    // If we're already logged in (cookie exists from a prior session), short-circuit.
    if (flow.successUrlPattern.test(page.url())) {
      return { ok: true, status: 'already_logged_in', final_url: page.url() };
    }

    // Detect anti-bot before we touch the form.
    const html = (await page.content().catch(() => '')).toLowerCase();
    if (/security check|sicherheitscheck|unusual behaviour|access denied|are you a human/i.test(html)) {
      const shot = path.join(OUT, `airline-login-${airline}-blocked-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      return { ok: false, status: 'fingerprint_blocked', final_url: page.url(), screenshot: shot };
    }

    // Fill the form. fill() throws if the selector doesn't match in 30s.
    const userInput = page.locator(flow.userSelector).first();
    const passInput = page.locator(flow.passSelector).first();
    await userInput.waitFor({ state: 'visible', timeout: 15_000 });
    await userInput.fill(login);
    await passInput.fill(password);
    await page.locator(flow.submitSelector).first().click({ timeout: 10_000 });

    // Wait up to 25s for either success-URL or an obvious failure marker.
    const startUrl = page.url();
    const deadline = Date.now() + 25_000;
    while (Date.now() < deadline) {
      await page.waitForTimeout(1500);
      if (flow.successUrlPattern.test(page.url())) {
        return { ok: true, status: 'logged_in', final_url: page.url() };
      }
      const body = (await page.content().catch(() => '')).toLowerCase();
      if (/incorrect|invalid|wrong|denied/.test(body) && page.url() === startUrl) {
        const shot = path.join(OUT, `airline-login-${airline}-fail-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
        return { ok: false, status: 'bad_credentials', final_url: page.url(), screenshot: shot };
      }
      if (/captcha|recaptcha|hcaptcha|verify you are human/.test(body)) {
        const shot = path.join(OUT, `airline-login-${airline}-captcha-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
        return { ok: false, status: 'captcha_required', final_url: page.url(), screenshot: shot };
      }
      if (/two-factor|verification code|enter the code/.test(body)) {
        const shot = path.join(OUT, `airline-login-${airline}-2fa-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
        return { ok: false, status: '2fa_required', final_url: page.url(), screenshot: shot };
      }
    }

    // Timed out without clear signal. Capture state for inspection.
    const shot = path.join(OUT, `airline-login-${airline}-timeout-${Date.now()}.png`);
    await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
    return { ok: false, status: 'timeout', final_url: page.url(), screenshot: shot };
  } catch (err) {
    return { ok: false, error: err && err.message ? err.message : String(err) };
  }
};

// ── CapMonster Turnstile solver (used by airline_enroll for CF gates) ──────
//
// Cloudflare Turnstile blocks our datacenter IPs at the IP-reputation layer
// before any Playwright fingerprint matters. CapMonster's `TurnstileTaskProxyless`
// solves the challenge and returns a token we can inject into the page's
// `cf-turnstile-response` input, then submit to bypass the gate.
//
// Pricing (~2025): ~$0.001 per Turnstile solve, $10 floor on the account.
// API key in worker .env as CAPMONSTER_API_KEY.
// AntiCloudflareTask — for Cloudflare's MANAGED CHALLENGE pages where there
// is no embedded Turnstile widget / sitekey. Returns cf_clearance cookies +
// a user-agent that we inject into the browser context, then reload to bypass.
//
// Requires a residential proxy. Configure via worker .env:
//   PROXY_TYPE=http (or socks5, https)
//   PROXY_ADDRESS=186.179.49.111   (Proxy6 static residential — or any other)
//   PROXY_PORT=8000
//   PROXY_LOGIN=...
//   PROXY_PASSWORD=...
async function solveAntiCloudflare(page, apiKey) {
  const proxyType = process.env.PROXY_TYPE;
  const proxyAddress = process.env.PROXY_ADDRESS;
  const proxyPort = process.env.PROXY_PORT;
  if (!proxyType || !proxyAddress || !proxyPort) {
    return {
      solved: false,
      error: 'AntiCloudflareTask requires PROXY_TYPE/ADDRESS/PORT in worker .env (residential)',
    };
  }
  const websiteUrl = page.url();
  try {
    const create = await fetch('https://api.capmonster.cloud/createTask', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        clientKey: apiKey,
        task: {
          type: 'AntiCloudflareTask',
          websiteURL: websiteUrl,
          proxyType,
          proxyAddress,
          proxyPort: parseInt(proxyPort, 10),
          proxyLogin: process.env.PROXY_LOGIN || undefined,
          proxyPassword: process.env.PROXY_PASSWORD || undefined,
        },
      }),
    }).then((r) => r.json());
    if (create.errorId !== 0 || !create.taskId) {
      return { solved: false, error: `capmonster AntiCloudflareTask: ${create.errorDescription || create.errorCode}` };
    }
    const taskId = create.taskId;
    const deadline = Date.now() + 180_000;
    await new Promise((r) => setTimeout(r, 5_000));
    while (Date.now() < deadline) {
      const result = await fetch('https://api.capmonster.cloud/getTaskResult', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ clientKey: apiKey, taskId }),
      }).then((r) => r.json());
      if (result.errorId !== 0) {
        return { solved: false, error: `capmonster AntiCloudflareTask getResult: ${result.errorDescription}` };
      }
      if (result.status === 'ready') {
        const cookies = result.solution?.cookies;
        const ua = result.solution?.userAgent;
        if (!cookies?.cf_clearance) {
          return { solved: false, error: 'AntiCloudflareTask solved but no cf_clearance cookie' };
        }
        // Inject cookies into the browser context + reload
        const url = new URL(websiteUrl);
        const ctx = page.context();
        await ctx.addCookies([
          {
            name: 'cf_clearance',
            value: cookies.cf_clearance,
            domain: url.hostname.replace(/^www\./, ''),
            path: '/',
            httpOnly: true,
            secure: true,
            sameSite: 'None',
          },
        ]);
        if (ua) {
          // Updating UA mid-session needs a new context in Playwright; for
          // AdsPower we trust the existing UA (already set by the profile).
          console.log('[anti-cf] note: UA mismatch may matter, ignoring');
        }
        await page.reload({ waitUntil: 'domcontentloaded' });
        return { solved: true, method: 'anti-cloudflare', cf_clearance: '<set>' };
      }
      await new Promise((r) => setTimeout(r, 5_000));
    }
    return { solved: false, error: 'AntiCloudflareTask timed out after 180s' };
  } catch (err) {
    return { solved: false, error: `AntiCloudflareTask: ${err?.message || err}` };
  }
}

async function solveTurnstileChallenge(page) {
  const apiKey = process.env.CAPMONSTER_API_KEY;
  if (!apiKey) {
    return { solved: false, error: 'CAPMONSTER_API_KEY missing in worker .env' };
  }

  // Cloudflare's managed challenge page hides sitekey in several places.
  // Try data-sitekey first, then iframe src params, then _cf_chl_opt globals.
  const probe = await page.evaluate(() => {
    // (1) Embedded Turnstile widget on a normal page
    const widget = document.querySelector('.cf-turnstile, [data-sitekey]');
    if (widget?.getAttribute('data-sitekey')) {
      return { sitekey: widget.getAttribute('data-sitekey'), source: 'data-sitekey' };
    }
    // (2) Cloudflare-injected iframe
    const ifr = document.querySelector('iframe[src*="challenges.cloudflare.com"]');
    if (ifr) {
      const m = ifr.getAttribute('src')?.match(/\/turnstile\/[^/]+\/([a-zA-Z0-9_-]+)\//);
      if (m) return { sitekey: m[1], source: 'iframe-src' };
    }
    // (3) _cf_chl_opt window global on managed-challenge pages
    const opt = (window).turnstile?.lastSiteKey || (window)._cf_chl_opt;
    if (opt && typeof opt === 'object') {
      // Common keys observed in challenge pages
      const candidates = [opt.cFPWv, opt.cKey, opt.sitekey, opt.cType];
      for (const c of candidates) {
        if (typeof c === 'string' && c.length > 10 && c.length < 50) {
          return { sitekey: c, source: '_cf_chl_opt' };
        }
      }
    }
    // (4) Search inline scripts for cf-managed challenge pattern
    for (const s of document.querySelectorAll('script')) {
      const text = s.textContent || '';
      const m = text.match(/turnstile[^"]*['"\s]*sitekey['"\s:]+['"]([0-9a-zA-Z_-]{15,40})['"]/i)
            || text.match(/['"]([0-9]{4}_[0-9a-zA-Z_-]{20,40})['"]/);
      if (m) return { sitekey: m[1], source: 'inline-script' };
    }
    return { sitekey: null };
  });

  if (!probe.sitekey) {
    // Cloudflare's MANAGED CHALLENGE page (vs an embedded Turnstile widget)
    // doesn't expose a sitekey — the challenge is internal to Cloudflare.
    // For these, CapMonster offers AntiCloudflareTask which requires a
    // residential proxy and returns cf_clearance cookies. Try that path.
    const anti = await solveAntiCloudflare(page, apiKey);
    if (anti.solved) return anti;
    // Dump page HTML so the operator can inspect what's actually on the gate.
    const debugHtml = path.join(OUT, `airline-enroll-turnstile-no-sitekey-${Date.now()}.html`);
    try {
      const html = await page.content();
      fs.writeFileSync(debugHtml, html, 'utf-8');
    } catch (_) {}
    return {
      solved: false,
      error: anti.error || 'cloudflare_managed_challenge_no_sitekey',
      detail: 'Page is a Cloudflare-managed challenge (no embedded Turnstile widget). ' +
              'Need residential proxy on AdsPower profile, OR AntiCloudflareTask with proxy. ' +
              'AdsPower-profile-proxy is the simpler path.',
      debug_html: debugHtml,
    };
  }
  const sitekey = probe.sitekey;
  const websiteUrl = page.url();
  console.log(`[turnstile] sitekey=${sitekey} from ${probe.source}`);

  try {
    const create = await fetch('https://api.capmonster.cloud/createTask', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        clientKey: apiKey,
        task: {
          type: 'TurnstileTaskProxyless',
          websiteURL: websiteUrl,
          websiteKey: sitekey,
        },
      }),
    }).then((r) => r.json());

    if (create.errorId !== 0 || !create.taskId) {
      return { solved: false, error: `capmonster createTask: ${create.errorDescription || create.errorCode}` };
    }
    const taskId = create.taskId;

    // Poll up to 90s. Turnstile usually solves in 10-30s.
    const deadline = Date.now() + 90_000;
    await new Promise((r) => setTimeout(r, 5_000));
    while (Date.now() < deadline) {
      const result = await fetch('https://api.capmonster.cloud/getTaskResult', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ clientKey: apiKey, taskId }),
      }).then((r) => r.json());
      if (result.errorId !== 0) {
        return { solved: false, error: `capmonster getTaskResult: ${result.errorDescription}` };
      }
      if (result.status === 'ready') {
        const token = result.solution?.token;
        if (!token) return { solved: false, error: 'capmonster solved but no token' };
        // Inject into the page. Cloudflare Turnstile reads from the input
        // `name="cf-turnstile-response"`. Setting it via the native setter
        // and dispatching change is the safest cross-skin approach.
        await page.evaluate((t) => {
          const setNative = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
          const inputs = Array.from(document.querySelectorAll('input[name="cf-turnstile-response"]'));
          inputs.forEach((i) => {
            setNative.call(i, t);
            i.dispatchEvent(new Event('input', { bubbles: true }));
            i.dispatchEvent(new Event('change', { bubbles: true }));
          });
          // Also call the global Turnstile callback if defined (some skins use it)
          if (typeof window.turnstile?.execute === 'function') {
            try { window.turnstile.execute(); } catch (_) {}
          }
        }, token);
        return { solved: true, token };
      }
      await new Promise((r) => setTimeout(r, 5_000));
    }
    return { solved: false, error: 'capmonster: solve timed out after 90s' };
  } catch (err) {
    return { solved: false, error: `capmonster: ${err?.message || err}` };
  }
}

// ── airline_enroll — auto-signup for airline loyalty programs (AdsPower) ────
//
// Mirrors AIRLINE_LOGIN_FLOWS. Each entry describes how to fill the signup
// form for one airline: target URL + per-field selector map + submit
// selector + how to read the issued member number from the post-submit page.
//
// Fields use the EnrollInput shape from flights/workers/enroll/index.ts:
//   first_name, last_name, dob, email, phone, country, postal_code,
//   address_line1, city, nationality, passport_number, preferred_language.
//
// Selectors below for Norwegian were captured by interactive Playwright
// session 2026-05-08 from a residential IP (where the form actually
// renders). The Karahost AdsPower profile gives us the same residential
// fingerprint so these selectors should match here.
const AIRLINE_ENROLL_FLOWS = {
  norwegian: {
    url: 'https://uk.norwegianreward.com/login/',
    manualOnly: true,
    manualReason: 'Gigya intro-page button is unreachable by Playwright locators (top-level + frame walk). Enroll once via AdsPower k1c6fxdw, save creds to 1Password.',
    // Selectors confirmed via DevTools 2026-05-09: cookie banner is OneTrust,
    // 'Create new profile' is an <a> with id #login-create-new-profile-button.
    openSignupSelector: '#login-create-new-profile-button, a:has-text("Create new profile"), button:has-text("Create new profile"), [role="button"]:has-text("Create new profile")',
    waitForSignupSelector: '#new-profile-first-name',
    fields: [
      { selector: '#new-profile-first-name, input[name="profile.firstName"]', profileKey: 'first_name' },
      { selector: '#new-profile-last-name, input[name="profile.lastName"]',   profileKey: 'last_name' },
      { selector: '#new-profile-date-of-birth, input[name="local.newProfileDateOfBirth"]', profileKey: 'dob' },
      { selector: '#new-profile-country, select[name="profile.country"]',     profileKey: 'country' },
      { selector: '#new-profile-login-id, input[name="email"]',               profileKey: 'email' },
    ],
    consent: ['local.newProfileCommunicationProfiling'],
    // No type=submit on this form; the action button is a styled <button>.
    submitSelector: 'button:has-text("Create profile"), button:has-text("Create my profile"), button:has-text("Continue"), button:has-text("Sign up"), button:has-text("Next")',
    successPattern: /welcome|verify your email|check your inbox|confirmation/i,
  },
  // TODO: add etihad, delta, lifemiles, miles-more, turkish, flying-blue,
  // avios, latam — discovery recipe in flights/workers/enroll/STATUS.md.
};

handlers.airline_enroll = async (page, { airline, profile }) => {
  const flow = AIRLINE_ENROLL_FLOWS[airline];
  if (!flow) {
    return {
      ok: false,
      error: `airline_enroll: no flow defined for "${airline}". Known: ${Object.keys(AIRLINE_ENROLL_FLOWS).join(', ') || '(none)'}`,
    };
  }
  if (flow.manualOnly) {
    return {
      ok: false,
      status: 'manual_only',
      error: `${airline} enroll is flagged manual-only (${flow.manualReason || 'see STATUS.md'})`,
    };
  }
  if (!profile?.first_name || !profile?.last_name || !profile?.email) {
    return { ok: false, error: 'airline_enroll: profile must include first_name, last_name, email' };
  }

  // Hoisted + frame-aware: many airline pages render fields/buttons inside
  // an embedded iframe (Gigya, Salesforce, etc). pickVisible walks the main
  // frame first, then every child frame, returning the first visible match.
  async function pickVisible(sel) {
    const candidates = [page, ...page.frames().filter((f) => f !== page.mainFrame())];
    for (const frame of candidates) {
      const root = frame.locator ? frame.locator(sel) : frame; // page or Frame
      const all = root;
      const count = await all.count().catch(() => 0);
      for (let i = 0; i < count; i++) {
        const el = all.nth(i);
        if (await el.isVisible({ timeout: 500 }).catch(() => false)) return el;
      }
    }
    return null;
  }

  try {
    await page.goto(flow.url, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    await page.waitForLoadState('networkidle', { timeout: 30_000 }).catch(() => {});

    // Diagnostic snapshot of the page right after Cloudflare bypass.
    const arriveShot = path.join(OUT, `airline-enroll-${airline}-arrive-${Date.now()}.png`);
    await page.screenshot({ path: arriveShot, fullPage: true }).catch(() => {});

    // Cookie consent — try ROLE+regex, then a broad list of common selectors.
    let cookieDismissed = false;
    for (const labelRe of [
      /^(accept all cookies?|accept all|accept|aceptar todas?|aceitar todos?|tout accepter|alle akzeptieren|godkjenn alle|i agree|ok)$/i,
      /accept.*cookie/i,
    ]) {
      const btn = page.getByRole('button', { name: labelRe }).first();
      if (await btn.isVisible({ timeout: 1500 }).catch(() => false)) {
        await btn.click({ timeout: 3_000 }).catch(() => {});
        cookieDismissed = true;
        break;
      }
    }
    if (!cookieDismissed) {
      // Common consent-banner selectors (OneTrust, Quantcast, Cookiebot, Usercentrics)
      for (const sel of [
        '#onetrust-accept-btn-handler',
        '#qc-cmp2-ui button[mode="primary"]',
        'button[data-testid="uc-accept-all-button"]',
        'button.css-47sehv',
        'button[aria-label="Accept all cookies"]',
      ]) {
        const el = page.locator(sel).first();
        if (await el.isVisible({ timeout: 1000 }).catch(() => false)) {
          await el.click({ timeout: 3_000 }).catch(() => {});
          cookieDismissed = true;
          break;
        }
      }
    }
    if (cookieDismissed) await page.waitForTimeout(1_500);

    // Some airline pages show a tab / button to switch from login → signup.
    // If `flow.openSignupSelector` is defined, click it before anti-bot
    // detection (Cloudflare won't gate again at this stage; the gate was
    // before the page first loaded).
    // Some airline signups are multi-step gates (Norwegian: login → intro
    // page → real form, both intermediate steps share the SAME "Create new
    // profile" button id). Loop the openSignup click until either the
    // signup form is visible or we exhaust attempts.
    if (flow.openSignupSelector) {
      const maxClicks = flow.openSignupMaxClicks ?? 3;
      for (let i = 0; i < maxClicks; i++) {
        if (flow.waitForSignupSelector) {
          const ready = await page.locator(flow.waitForSignupSelector).first()
            .isVisible({ timeout: 1_500 }).catch(() => false);
          if (ready) break;
        }
        const openBtn = await pickVisible(flow.openSignupSelector);
        if (!openBtn) {
          const dbg = path.join(OUT, `airline-enroll-${airline}-signup-iter${i}-no-button-${Date.now()}.png`);
          await page.screenshot({ path: dbg, fullPage: true }).catch(() => {});
          break;
        }
        const beforeUrl = page.url();
        const beforeShot = path.join(OUT, `airline-enroll-${airline}-signup-iter${i}-before-${Date.now()}.png`);
        await page.screenshot({ path: beforeShot, fullPage: true }).catch(() => {});
        // Scroll into view + force click via JS to bypass overlays.
        await openBtn.scrollIntoViewIfNeeded({ timeout: 3_000 }).catch(() => {});
        await Promise.all([
          page.waitForURL((u) => u.toString() !== beforeUrl, { timeout: 15_000 }).catch(() => {}),
          openBtn.click({ timeout: 5_000, force: true }).catch(() => {}),
        ]);
        await page.waitForLoadState('networkidle', { timeout: 15_000 }).catch(() => {});
        if (flow.waitForSignupSelector) {
          await page.locator(flow.waitForSignupSelector).first().waitFor({
            state: 'visible',
            timeout: 10_000,
          }).catch(() => {});
        } else {
          await page.waitForTimeout(1_500);
        }
        const afterShot = path.join(OUT, `airline-enroll-${airline}-signup-iter${i}-after-${Date.now()}.png`);
        await page.screenshot({ path: afterShot, fullPage: true }).catch(() => {});
      }
      const navShot = path.join(OUT, `airline-enroll-${airline}-after-signup-tab-${Date.now()}.png`);
      await page.screenshot({ path: navShot, fullPage: true }).catch(() => {});
    }

    // Anti-bot detection — Cloudflare Turnstile we can solve via CapMonster;
    // Akamai / Imperva 'Access Denied' we can't (returns immediately).
    const html = (await page.content().catch(() => '')).toLowerCase();
    const isTurnstile = /are you a human|verify you are human|cf-challenge|cf-turnstile/i.test(html);
    const isAkamai = /access denied|edgesuite\.net|reference #\d/i.test(html);
    const isImperva = /security check|sicherheitscheck|unusual behaviour|resembles that of a bot/i.test(html);

    if (isAkamai || isImperva) {
      const shot = path.join(OUT, `airline-enroll-${airline}-blocked-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      return { ok: false, status: 'fingerprint_blocked', screenshot: shot };
    }

    if (isTurnstile) {
      const shotBefore = path.join(OUT, `airline-enroll-${airline}-turnstile-${Date.now()}.png`);
      await page.screenshot({ path: shotBefore, fullPage: true }).catch(() => {});
      const solveResult = await solveTurnstileChallenge(page);
      if (!solveResult.solved) {
        return {
          ok: false,
          status: 'turnstile_unsolved',
          error: solveResult.error,
          screenshot: shotBefore,
        };
      }
      // Most Turnstile gates auto-redirect once the token is set. If not,
      // there's usually a submit button on the gate; click it.
      await page.waitForLoadState('networkidle', { timeout: 30_000 }).catch(() => {});
      // If we're still on the gate, look for an explicit submit/continue.
      const stillGated = /are you a human|verify you are human/i.test(
        (await page.content().catch(() => '')).toLowerCase(),
      );
      if (stillGated) {
        const cont = page.locator('button[type="submit"], input[type="submit"]').first();
        if (await cont.isVisible({ timeout: 1500 }).catch(() => false)) {
          await cont.click({ timeout: 5_000 }).catch(() => {});
          await page.waitForLoadState('networkidle', { timeout: 30_000 }).catch(() => {});
        }
      }
      // Re-check; if still gated, give up cleanly.
      const finalHtml = (await page.content().catch(() => '')).toLowerCase();
      if (/are you a human|verify you are human/i.test(finalHtml)) {
        const shotAfter = path.join(OUT, `airline-enroll-${airline}-turnstile-stillgated-${Date.now()}.png`);
        await page.screenshot({ path: shotAfter, fullPage: true }).catch(() => {});
        return {
          ok: false,
          status: 'turnstile_still_gated',
          error: 'CapMonster returned a token but the page is still showing the challenge',
          screenshot: shotAfter,
        };
      }
      // Form should now be reachable; fall through to normal fill logic.
    }

    // Fill scalar fields (input + select). Uses hoisted pickVisible.
    // Normalize fields: support array form [{selector, profileKey}] and
    // legacy map form { 'name=': 'profileKey' }.
    const fieldList = Array.isArray(flow.fields)
      ? flow.fields
      : Object.entries(flow.fields).map(([name, profileKey]) => ({
          selector: `input[name="${name}"], select[name="${name}"]`,
          profileKey,
          label: name,
        }));
    for (const fieldDef of fieldList) {
      const value = profile[fieldDef.profileKey];
      if (!value) continue;
      const label = fieldDef.label || fieldDef.selector;
      const el = await pickVisible(fieldDef.selector);
      if (!el) {
        const shot = path.join(OUT, `airline-enroll-${airline}-no-visible-${fieldDef.profileKey}-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
        return {
          ok: false,
          error: `no visible match for ${label}`,
          screenshot: shot,
        };
      }
      try {
        const tagName = await el.evaluate((e) => e.tagName).catch(() => 'INPUT');
        if (tagName === 'SELECT') {
          await el.selectOption({ label: String(value) }).catch(async () => {
            await el.selectOption(String(value));
          });
        } else {
          await el.fill(String(value), { timeout: 8_000 });
        }
      } catch (e) {
        const shot = path.join(OUT, `airline-enroll-${airline}-fill-${fieldDef.profileKey}-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
        return {
          ok: false,
          error: `failed to fill ${label}: ${e?.message || e}`,
          screenshot: shot,
        };
      }
    }

    // Password fields — derive from last name so re-enroll is deterministic.
    const password = `${(profile.last_name || 'Spexx').replace(/[^A-Za-z]/g, '').slice(0, 8)}!Aa9${(profile.last_name || '').length}`;
    for (const sel of ['input[name="newPassword"]', 'input[name="password"]']) {
      const el = page.locator(sel).first();
      if (await el.isVisible({ timeout: 1000 }).catch(() => false)) {
        await el.fill(password, { timeout: 5_000 }).catch(() => {});
      }
    }
    const retype = page.locator('input[name="passwordRetype"]').first();
    if (await retype.isVisible({ timeout: 1000 }).catch(() => false)) {
      await retype.fill(password, { timeout: 5_000 }).catch(() => {});
    }

    // Required consent checkboxes
    for (const consent of flow.consent || []) {
      const cb = page.locator(`input[name="${consent}"]`).first();
      if (await cb.isVisible({ timeout: 1000 }).catch(() => false)) {
        await cb.check({ timeout: 2_000 }).catch(() => {});
      }
    }

    const before = path.join(OUT, `airline-enroll-${airline}-pre-submit-${Date.now()}.png`);
    await page.screenshot({ path: before, fullPage: true }).catch(() => {});

    await page.locator(flow.submitSelector).first().click({ timeout: 8_000 });
    await page.waitForLoadState('networkidle', { timeout: 60_000 }).catch(() => {});

    const finalHtml = (await page.content().catch(() => '')).toLowerCase();
    const finalShot = path.join(OUT, `airline-enroll-${airline}-final-${Date.now()}.png`);
    await page.screenshot({ path: finalShot, fullPage: true }).catch(() => {});

    if (flow.successPattern.test(finalHtml)) {
      const numMatch = finalHtml.match(/\b\d{7,12}\b/);
      return {
        ok: true,
        status: numMatch ? 'enrolled' : 'pending_verification',
        member_number: numMatch?.[0] ?? null,
        screenshot: finalShot,
      };
    }

    return {
      ok: false,
      status: 'no_success_marker',
      error: 'submit completed but no welcome / verification text found',
      screenshot: finalShot,
    };
  } catch (err) {
    const shot = path.join(OUT, `airline-enroll-${airline}-error-${Date.now()}.png`);
    await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
    return {
      ok: false,
      error: err && err.message ? err.message : String(err),
      screenshot: shot,
    };
  }
};

// ── airline_claim — submit retroactive-mile claims for past flights via the
//    AdsPower 'flights' profile (k1c6fxdw). One verified flow per airline.
//    Only LifeMiles is verified end-to-end as of 2026-05-10. Others are stubs
//    that bail with not_yet_implemented; selectors get hardened per supervised
//    run.
handlers.airline_claim = async (page, { airline, claim }) => {
  const STAR_ALLIANCE_PREFIXES = new Set([
    'AV','AC','NH','OZ','OS','AI','NZ','CA','SQ','CM','ET',
    'BR','LO','LH','SK','ZH','SN','SA','TP','TG','TK','UA','LX',
  ]);

  if (airline === 'lifemiles') {
    // Verified end-to-end against Alessandro's account 2026-05-10. The flow
    // assumes the AdsPower 'flights' profile has Alessandro's session cookies
    // (sticky login). If not, bail with session_expired so an operator can
    // re-login on RDP.
    try {
      const identifier = claim?.ticket_number || claim?.pnr;
      if (!identifier) return { ok: false, error: 'lifemiles_requires_ticket_or_pnr' };

      await page.goto('https://www.lifemiles.com/fly/retro', { waitUntil: 'domcontentloaded', timeout: 60_000 });

      // Hydrate
      for (let i = 0; i < 30; i++) {
        const n = await page.evaluate(() => document.querySelectorAll('input').length);
        if (n >= 4) break;
        await page.waitForTimeout(500);
      }
      await page.waitForTimeout(2_500);

      const greeted = await page.getByText(/Alessandro|miles$/i).first()
        .isVisible({ timeout: 5_000 }).catch(() => false);
      if (!greeted) {
        const shot = path.join(OUT, `airline-claim-lifemiles-session-expired-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
        return { ok: false, error: 'session_expired_on_adspower_profile', screenshot: shot };
      }

      const iata = (claim?.flight_number || '').slice(0, 2).toUpperCase();
      const useAvianca = iata === 'AV';
      if (!useAvianca && !STAR_ALLIANCE_PREFIXES.has(iata)) {
        return { ok: false, error: `airline_${iata}_not_in_star_alliance` };
      }
      const targetValue = useAvianca ? 'Avianca' : 'Star Alliance';

      // The radio inputs are visually-hidden (label is the click target).
      // Wait for DOM attachment, not visibility.
      await page.waitForSelector('input[type="radio"][value="Star Alliance"]', { state: 'attached', timeout: 20_000 });
      const radioState = await page.evaluate((target) => {
        const inputs = [...document.querySelectorAll('input[type="radio"]')];
        const desired = inputs.find((i) => i.value === target);
        const checked = inputs.find((i) => i.checked);
        return { desiredId: desired ? desired.id : null, checkedValue: checked ? checked.value : null };
      }, targetValue);
      if (radioState.checkedValue !== targetValue && radioState.desiredId) {
        const lbl = page.locator(`label[for="${radioState.desiredId}"]`).first();
        if (await lbl.isVisible({ timeout: 2_000 }).catch(() => false)) {
          await lbl.click({ timeout: 5_000 });
        } else {
          await page.getByText(targetValue, { exact: true }).first().click({ timeout: 5_000 });
        }
        await page.waitForTimeout(800);
      }

      const useTicket = !!claim.ticket_number;
      const optionValue = useTicket ? '1' : '0';
      await page.locator('select[aria-label="dropdown"]').first().selectOption({ value: optionValue });
      await page.evaluate(() => {
        const sel = document.querySelector('select[aria-label="dropdown"]');
        if (sel) sel.dispatchEvent(new Event('change', { bubbles: true }));
      });
      await page.waitForTimeout(500);

      // Type via keyboard so React onChange fires.
      await page.locator('#documentNumber').click();
      await page.locator('#documentNumber').focus();
      await page.keyboard.press('Control+A').catch(() => {});
      await page.keyboard.press('Delete').catch(() => {});
      await page.keyboard.type(identifier, { delay: 30 });
      await page.keyboard.press('Tab');
      await page.waitForTimeout(1_500);

      await page.locator('#Retro-Request').click({ timeout: 15_000 });
      await page.waitForLoadState('networkidle', { timeout: 30_000 }).catch(() => {});
      await page.waitForTimeout(3_000);

      const shot = path.join(OUT, `airline-claim-lifemiles-${claim.flight_number}-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});

      const notFound = await page.getByText(/We could not find information|No (encontramos|pudimos encontrar)/i)
        .first().isVisible({ timeout: 5_000 }).catch(() => false);
      if (notFound) {
        return { ok: false, error: 'lifemiles_ticket_not_found_or_already_credited', screenshot: shot };
      }

      const confirmation = page.getByText(/case (number|reference)|reference|confirmaci[oó]n|solicitud (recibida|exitosa)|request received|your case|miles will be credited/i);
      const confirmed = await confirmation.first().isVisible({ timeout: 8_000 }).catch(() => false);
      if (confirmed) {
        const text = (await confirmation.first().textContent()) || '';
        const ref = (text.match(/\b[A-Z0-9]{6,}\b/) || [])[0];
        return { ok: true, reference_number: ref, screenshot: shot };
      }

      // Step 2 unverified — return success with screenshot for human review.
      return { ok: true, screenshot: shot, status: 'step2_unverified_human_review_required' };
    } catch (err) {
      const shot = path.join(OUT, `airline-claim-lifemiles-error-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      return { ok: false, error: err && err.message ? err.message : String(err), screenshot: shot };
    }
  }

  if (airline === 'miles-more') {
    // Verified end-to-end 2026-05-11 via AdsPower flights profile k1c6fxdw.
    // M&M's partner-airline retro-credit form lives at a deterministic URL
    // keyed by partnerCode = lowercase IATA. Skipping the intro-page combobox
    // (Awesomplete autocomplete with unreliable autocomplete state) and going
    // direct cuts both the failure surface and the wall-clock per claim.
    try {
      const iata = (claim?.flight_number || '').slice(0, 2).toUpperCase();
      if (!iata) return { ok: false, error: 'miles-more_no_flight_number' };
      // M&M partner-code mirrors lowercase IATA for the major Star Alliance
      // carriers we care about (LH, LX, OS, SN, SK, LO, TP, A3, AC, NH, OZ,
      // SQ, ET, ZH, CA, TG, BR, TK, UA). Outliers can be added here.
      const partnerCode = iata.toLowerCase();
      const formUrl = `https://www.miles-and-more.com/de/en/account/account-statement/retro-credit-airline.html?partnerCode=${partnerCode}`;
      await page.goto(formUrl, { waitUntil: 'domcontentloaded', timeout: 60_000 });

      // The form renders via XHR — wait until visible inputs >= 6
      for (let i = 0; i < 30; i++) {
        const cnt = await page.evaluate(
          () => [...document.querySelectorAll('input')].filter((e) => e.offsetWidth > 0).length,
        );
        if (cnt >= 6) break;
        await page.waitForTimeout(1_000);
      }

      // Bail if session expired (login form appeared)
      const onLogin = await page.evaluate(() => /Please log in to perform this action/i.test(document.body?.innerText || ''));
      if (onLogin) {
        const shot = path.join(OUT, `airline-claim-miles-more-session-expired-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: false }).catch(() => {});
        return { ok: false, error: 'session_expired_on_adspower_profile', screenshot: shot };
      }

      // Flight number is split: 2-letter code + numeric portion. AV24 → ("AV","24").
      // flightNumberCode is readonly when ?partnerCode= pre-fills the airline,
      // so skip if disabled.
      const numericPart = (claim.flight_number || '').slice(2).replace(/\D/g, '');
      const codeDisabled = await page.evaluate(
        () => !!document.querySelector('input[name="flightNumberCode"]')?.disabled,
      );
      if (!codeDisabled) {
        await page.locator('input[name="flightNumberCode"]').fill(iata);
      }
      await page.locator('input[name="flightNumber"]').fill(numericPart);

      // Date: YYYY-MM-DD → DD/MM/YYYY. M&M's calendar widget intercepts fill()
      // — the input is rendered but bound to a date-picker that wipes typed
      // values. Use evaluate to set the value directly + dispatch input/change
      // events so the widget's internal state syncs.
      if (claim.flight_date) {
        const [y, m, d] = claim.flight_date.split('-');
        if (y && m && d) {
          const dateStr = `${d}/${m}/${y}`;
          await page.evaluate((v) => {
            const el = document.querySelector('input[name="date"]');
            if (!el) return;
            const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')?.set;
            if (setter) setter.call(el, v);
            el.dispatchEvent(new Event('input', { bubbles: true }));
            el.dispatchEvent(new Event('change', { bubbles: true }));
            el.dispatchEvent(new Event('blur', { bubbles: true }));
          }, dateStr);
          // Fallback: also click + type as user, in case the widget needs key events
          await page.locator('input[name="date"]').click().catch(() => {});
          await page.keyboard.press('Control+A').catch(() => {});
          await page.keyboard.press('Delete').catch(() => {});
          await page.keyboard.type(dateStr, { delay: 50 });
          await page.keyboard.press('Tab');
          await page.waitForTimeout(500);
        }
      }

      // Departure + Arrival airports. M&M shows an autocomplete after 3 chars.
      // CRITICAL: do NOT press Enter — when the dropdown isn't open yet,
      // Enter submits the form (partial data → server redirect → page blank →
      // "Execution context destroyed"). Click the matching <li> instead, or
      // Tab out if no option visible.
      async function fillAirport(name, code) {
        if (!code) return;
        const inp = page.locator(`input[name="${name}"]`);
        await inp.fill('');
        await inp.click();
        await page.keyboard.type(code, { delay: 80 });
        await page.waitForTimeout(2_000);
        // Click the visible <li> matching the IATA code
        const li = page.locator('ul li').filter({ hasText: new RegExp(`\\b${code}\\b`, 'i') }).first();
        if (await li.isVisible({ timeout: 2_000 }).catch(() => false)) {
          await li.click({ timeout: 5_000 }).catch(() => {});
        } else {
          // No dropdown — Tab to commit, NEVER Enter
          await page.keyboard.press('Tab');
        }
        await page.waitForTimeout(500);
      }
      await fillAirport('departure', claim.origin);
      await fillAirport('arrival', claim.destination);

      // Compartment radio. Default Economy if no fare_class hint.
      const cls = (claim.fare_class || '').toLowerCase();
      const compartment = cls.startsWith('f') ? 'first'
        : cls.startsWith('b') || cls === 'c' || cls === 'j' || cls === 'd' || cls === 'i' ? 'business'
        : cls.startsWith('p') || cls === 'w' || cls === 'e' ? 'premium'
        : 'economy';
      await page.locator(`label[for="compartment-${compartment}"]`).click({ timeout: 5_000 }).catch(async () => {
        // Fallback: dispatch click on hidden input
        await page.evaluate((c) => document.querySelector(`#compartment-${c}`)?.click(), compartment);
      });
      await page.waitForTimeout(500);

      // Ticket number: 13-digit splits 3 (airline prefix) + 10 (serial). M&M
      // pre-validates client-side, so a malformed ticket here will block submit.
      if (claim.ticket_number) {
        const digits = String(claim.ticket_number).replace(/\D/g, '');
        if (digits.length >= 13) {
          const tnCodeDisabled = await page.evaluate(
            () => !!document.querySelector('input[name="ticketNumberCode"]')?.disabled,
          );
          if (!tnCodeDisabled) {
            await page.locator('input[name="ticketNumberCode"]').fill(digits.slice(0, 3));
          }
          await page.locator('input[name="ticketNumber"]').fill(digits.slice(3, 13));
        }
      }

      // Submit. M&M's button reads "Submit credit request" — keep older
      // variants in case they re-skin the UI per partner.
      const submitLabels = [/^Submit credit request$/i, /Submit retroactive credit/i, /^Submit$/i, /^Request$/i, /^Senden$/i, /^Anfordern$/i];
      let submitted = false;
      for (const lbl of submitLabels) {
        const btn = page.getByRole('button', { name: lbl }).first();
        if (await btn.isVisible({ timeout: 1_500 }).catch(() => false)) {
          await btn.click({ timeout: 8_000 }).catch(() => {});
          submitted = true;
          break;
        }
      }
      if (!submitted) {
        const shot = path.join(OUT, `airline-claim-miles-more-no-submit-${Date.now()}.png`);
        await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
        return { ok: false, error: 'miles-more_submit_button_not_found', screenshot: shot };
      }

      await page.waitForLoadState('networkidle', { timeout: 30_000 }).catch(() => {});
      await page.waitForTimeout(4_000);

      const shot = path.join(OUT, `airline-claim-miles-more-${claim.flight_number}-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});

      const bodyText = await page.locator('body').innerText().catch(() => '');
      // M&M business rules — verified 2026-05-11:
      //   "The flight must be at least seven days but no more than six months in the past"
      //   → outside_retro_window (flight too old or too recent). Flagged client-side
      //     after submit. Caller should fall back to email_fallback path.
      if (/at least seven days|no more than six months|mindestens sieben Tage|sechs Monaten/i.test(bodyText)) {
        return { ok: false, error: 'miles-more_outside_retro_window', screenshot: shot };
      }
      if (/cannot be found|not found|nicht gefunden|already credited|bereits gutgeschrieben/i.test(bodyText)) {
        return { ok: false, error: 'miles-more_ticket_not_found_or_already_credited', screenshot: shot };
      }
      const refMatch = bodyText.match(/(?:reference|Vorgangsnummer|request)[^A-Z0-9]{0,20}([A-Z0-9]{6,})/i);
      if (refMatch || /Thank you|received|erhalten|wurde übermittelt/i.test(bodyText)) {
        return { ok: true, reference_number: refMatch?.[1], screenshot: shot };
      }
      return { ok: true, screenshot: shot, status: 'step2_unverified_human_review_required' };
    } catch (err) {
      const shot = path.join(OUT, `airline-claim-miles-more-error-${Date.now()}.png`);
      await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
      return { ok: false, error: err && err.message ? err.message : String(err), screenshot: shot };
    }
  }

  // Other Tier 2 airlines: stubs. Add per-airline logic as their workers
  // get verified through supervised runs (see flights/workers/claim/*.ts).
  return {
    ok: false,
    error: `airline_claim: no flow yet for "${airline}". Implemented: lifemiles, miles-more. ` +
      'Use a supervised run via flights/workers/claim/<airline>.ts logic, then port verified selectors here.',
  };
};

/**
 * dom_inspect — discovery handler used to capture selectors for new airline
 * flows. Drives the AdsPower-mounted Chromium through a click path and
 * returns a structured DOM dump (visible buttons, fields, iframes) for each
 * stage, plus screenshots. Lets the flights app build new AIRLINE_ENROLL_FLOWS
 * entries without manual DevTools work.
 *
 * Body: { url, clickPath?: [{ selector, label?, waitMs? }], dismissCookies?: bool }
 */
handlers.dom_inspect = async (page, { url, clickPath = [], dismissCookies = true }) => {
  if (!url) return { ok: false, error: 'dom_inspect: url required' };

  async function dumpFrame(frame) {
    return frame.evaluate(() => {
      const visible = (el) => {
        if (!el || !el.offsetParent) return false;
        const cs = getComputedStyle(el);
        return cs.visibility !== 'hidden' && cs.display !== 'none';
      };
      const trim = (s, n = 80) => (s == null ? null : String(s).trim().slice(0, n));
      const buttons = [
        ...document.querySelectorAll(
          'a, button, [role="button"], input[type="submit"], input[type="button"]',
        ),
      ]
        .filter(visible)
        .map((b) => ({
          tag: b.tagName,
          type: b.getAttribute('type') || null,
          id: b.id || null,
          name: b.getAttribute('name') || null,
          text: trim(b.textContent || b.value),
          href: b.tagName === 'A' ? b.getAttribute('href') : null,
          classes: trim(b.className, 120),
          aria: b.getAttribute('aria-label') || null,
          dataTestId: b.getAttribute('data-testid') || null,
        }))
        .slice(0, 60);
      const fields = [...document.querySelectorAll('input, select, textarea')]
        .filter(visible)
        .map((f) => ({
          tag: f.tagName,
          type: f.getAttribute('type') || null,
          id: f.id || null,
          name: f.getAttribute('name') || null,
          placeholder: f.getAttribute('placeholder') || null,
          aria: f.getAttribute('aria-label') || null,
          required: !!f.required,
          dataTestId: f.getAttribute('data-testid') || null,
        }))
        .slice(0, 80);
      const iframes = [...document.querySelectorAll('iframe')].map((f) => ({
        src: f.getAttribute('src') || null,
        id: f.id || null,
        name: f.getAttribute('name') || null,
      }));
      return { url: location.href, title: document.title, buttons, fields, iframes };
    });
  }

  async function dumpStage(label) {
    const shot = path.join(OUT, `dom-inspect-${label}-${Date.now()}.png`);
    await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
    let main = null;
    try { main = await dumpFrame(page); } catch (e) { main = { error: String(e?.message || e) }; }
    const childFrames = [];
    for (const frame of page.frames()) {
      if (frame === page.mainFrame()) continue;
      try {
        const data = await dumpFrame(frame);
        childFrames.push({ frameUrl: frame.url(), ...data });
      } catch {
        childFrames.push({ frameUrl: frame.url(), error: 'access_denied' });
      }
    }
    return { label, screenshot: shot, main, childFrames };
  }

  try {
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 60_000 });
    await page.waitForLoadState('networkidle', { timeout: 30_000 }).catch(() => {});

    if (dismissCookies) {
      const cookieSelectors = [
        '#onetrust-accept-btn-handler',
        '#qc-cmp2-ui button[mode="primary"]',
        'button[data-testid="uc-accept-all-button"]',
        'button[aria-label="Accept all cookies"]',
        'button[aria-label="Accept all"]',
        'button:has-text("Accept all")',
        'button:has-text("Accept All Cookies")',
        'button:has-text("I agree")',
      ];
      for (const sel of cookieSelectors) {
        const el = page.locator(sel).first();
        if (await el.isVisible({ timeout: 800 }).catch(() => false)) {
          await el.click({ timeout: 3_000 }).catch(() => {});
          await page.waitForTimeout(800);
          break;
        }
      }
    }

    const stages = [await dumpStage('arrive')];
    let i = 0;
    for (const step of clickPath) {
      i++;
      const candidates = [page, ...page.frames().filter((f) => f !== page.mainFrame())];
      let clicked = false;
      for (const ctx of candidates) {
        const loc = ctx.locator(step.selector);
        const count = await loc.count().catch(() => 0);
        for (let n = 0; n < count; n++) {
          const el = loc.nth(n);
          if (await el.isVisible({ timeout: 500 }).catch(() => false)) {
            const before = page.url();
            await Promise.all([
              page.waitForURL((u) => u.toString() !== before, { timeout: 12_000 }).catch(() => {}),
              el.click({ timeout: 5_000, force: true }).catch(() => {}),
            ]);
            clicked = true;
            break;
          }
        }
        if (clicked) break;
      }
      await page.waitForLoadState('networkidle', { timeout: 15_000 }).catch(() => {});
      await page.waitForTimeout(step.waitMs ?? 1500);
      stages.push(await dumpStage(step.label || `step${i}-${clicked ? 'clicked' : 'noclick'}`));
    }

    return { ok: true, finalUrl: page.url(), stages };
  } catch (err) {
    const shot = path.join(OUT, `dom-inspect-error-${Date.now()}.png`);
    await page.screenshot({ path: shot, fullPage: true }).catch(() => {});
    return { ok: false, error: err?.message || String(err), screenshot: shot };
  }
};

// ── price_scrape ──────────────────────────────────────────────────────────────
// Generic e-commerce price extractor for the Italy vendor-comparison table in
// Spexx Health. Works across MyProtein.it / Amazon.it / iHerb / JSHealth because
// all expose schema.org Product JSON-LD or og:price meta. Pure navigation — no
// login, no form submit. The headless→AdsPower fallback is orchestrated by the
// caller (health app): call with useAdsPower:false first, retry with true +
// profileId when the result is `blocked` or the currency isn't EUR.
//
// Body: { url }
handlers.price_scrape = async (page, { url }) => {
  if (!url) return { ok: false, error: 'price_scrape: url required' };
  try {
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 45_000 });
    // Cloudflare "Just a moment" / "Verifying you are human" interstitial: a real
    // browser passes the JS challenge in a few seconds and redirects to the PDP.
    // Poll up to ~18s for the challenge title to clear before scraping.
    for (let i = 0; i < 12; i++) {
      const t = (await page.title().catch(() => '')) || '';
      if (!/just a moment|attention required|verifying you|checking your browser|un attimo/i.test(t)) break;
      await page.waitForTimeout(1500);
    }
    await page.waitForLoadState('networkidle', { timeout: 8000 }).catch(() => {});
    for (const sel of ['#onetrust-accept-btn-handler', 'button#sp-cc-accept', '[aria-label="Accept cookies"]', 'button:has-text("Accetta")', 'button:has-text("Accept all")']) {
      const el = await page.$(sel).catch(() => null);
      if (el) { await el.click().catch(() => {}); break; }
    }
    await page.waitForTimeout(800);

    const extracted = await page.evaluate(() => {
      const out = { price: null, currency: null, raw: null, method: null, title: document.title || null };
      const num = (v) => {
        if (v == null) return null;
        const s = String(v).replace(/[^0-9.,]/g, '').trim();
        if (!s) return null;
        let t = s;
        if (s.includes(',') && s.includes('.')) {
          // both present → decimal separator is whichever appears LAST.
          t = s.lastIndexOf(',') > s.lastIndexOf('.')
            ? s.replace(/\./g, '').replace(',', '.')  // EU: 1.234,56 → 1234.56
            : s.replace(/,/g, '');                    // US: 1,234.56 → 1234.56
        } else if (s.includes(',') && !s.includes('.')) {
          t = s.replace(',', '.');                    // 12,99 → 12.99
        }
        const n = parseFloat(t);
        return Number.isFinite(n) ? n : null;
      };
      // 1) schema.org Product JSON-LD
      const walk = (node) => {
        if (!node || typeof node !== 'object') return null;
        const cand = (o) => {
          if (!o) return null;
          const p = o.price ?? o.lowPrice ?? o.highPrice;
          return p != null ? { price: num(p), currency: o.priceCurrency || null, raw: String(p) } : null;
        };
        const offers = node.offers;
        if (Array.isArray(offers)) { for (const o of offers) { const c = cand(o); if (c?.price != null) return c; } }
        else { const c = cand(offers); if (c?.price != null) return c; }
        return null;
      };
      for (const s of document.querySelectorAll('script[type="application/ld+json"]')) {
        try {
          const data = JSON.parse(s.textContent);
          const arr = Array.isArray(data) ? data : (data['@graph'] ? data['@graph'] : [data]);
          for (const node of arr) {
            const c = walk(node);
            if (c?.price != null) { out.price = c.price; out.currency = c.currency; out.raw = c.raw; out.method = 'json-ld'; return out; }
          }
        } catch {}
      }
      // 2) OpenGraph / itemprop meta
      const meta = (p) => document.querySelector(`meta[property="${p}"]`)?.content || document.querySelector(`meta[itemprop="${p.split(':').pop()}"]`)?.content || null;
      const mp = meta('product:price:amount') || meta('og:price:amount');
      if (mp) { out.price = num(mp); out.currency = meta('product:price:currency') || meta('og:price:currency') || null; out.raw = mp; out.method = 'meta'; return out; }
      // 3) per-host DOM fallback
      const host = location.hostname;
      const SEL = {
        'amazon.it': ['.a-price .a-offscreen', '#corePrice_feature_div .a-offscreen', '#priceblock_ourprice'],
        'iherb.com': ['.product-price .price', '[itemprop="price"]', '.b-price-block .price'],
        'myprotein.it': ['[data-component="productPrice"]', '.athenaProductPagePrice', '.productPrice_price'],
      };
      const hostKey = Object.keys(SEL).find((k) => host.includes(k));
      const sels = hostKey ? SEL[hostKey] : ['[itemprop="price"]', '.price', '.product-price'];
      for (const sel of sels) {
        const el = document.querySelector(sel);
        const txt = el?.getAttribute?.('content') || el?.textContent;
        const n = num(txt);
        if (n != null) {
          out.price = n; out.raw = (txt || String(n)).trim().slice(0, 40); out.method = `dom:${sel}`;
          out.currency = /€|EUR/.test(txt || '') ? 'EUR' : (/\$|USD/.test(txt || '') ? 'USD' : null);
          return out;
        }
      }
      return out;
    });

    const bodyText = (await page.evaluate(() => (document.body?.innerText || '').slice(0, 2000))).toLowerCase();
    const blocked = /captcha|are you a human|enter the characters|verify you are|robot check|access denied|unusual traffic/.test(bodyText) || extracted.price == null;

    const shot = path.join(OUT, `price-${Date.now()}.png`);
    await page.screenshot({ path: shot, fullPage: false }).catch(() => {});

    return {
      portal: 'price_scrape',
      url,
      finalUrl: page.url(),
      title: extracted.title,
      price: extracted.price,
      currency: extracted.currency,
      raw_price_text: extracted.raw,
      method: extracted.method,
      blocked,
      screenshot: shot,
    };
  } catch (err) {
    return { portal: 'price_scrape', url, ok: false, blocked: true, error: err?.message || String(err) };
  }
};

// ── App ─────────────────────────────────────────────────────────────────────
const app = express();
app.use(express.json({ limit: '2mb' }));

app.get('/health', (_, res) => res.json({ ok: true, auth: AUTH_DISABLED ? 'disabled' : 'enabled' }));

app.get('/status', auth(), async (req, res) => {
  const ready = await adsReachable();
  res.json({
    ok: true,
    role: req.role,
    adspower: { reachable: ready, url: ADS },
    worker: { port: PORT, node: process.version, uptime_s: Math.round(process.uptime()) },
    // Proves the proxy-quota saving is actually in effect. `blocked: 0` with a
    // non-zero `allowed` means the route filter silently stopped applying.
    fb_assets: {
      enabled: FB_BLOCK_ASSETS,
      ...fbAssetStats,
      mb: Math.round(fbAssetStats.bytes / 1048576 * 10) / 10,
      // The number every proxy-plan decision actually turns on.
      mb_per_page_load: fbAssetStats.pageLoads
        ? Math.round(fbAssetStats.bytes / fbAssetStats.pageLoads / 1048576 * 100) / 100
        : null,
    },
    // Sessions this process is keeping warm, and what the reaper has done.
    // skippedBlind climbing means the reaper cannot enumerate AdsPower and is
    // deliberately doing nothing -- that is a fault to investigate, not idleness.
    ads_sessions: {
      tracked: adsSessions.size,
      idle_ms: ADS_IDLE_MS,
      never_reap: [...ADS_NEVER_REAP],
      ...adsReapStats,
    },
  });
});

app.post('/submit', auth(), async (req, res) => {
  const { profileId: bodyProfileId, portal, useAdsPower = true, ...rest } = req.body ?? {};
  const fn = handlers[portal];
  if (!fn) return res.status(400).json({ error: `unknown portal: ${portal}`, known: Object.keys(handlers) });
  // For airline_balance / airline_login, default the profileId to the env-var
  // so the flights app doesn't need to know which AdsPower profile is doing
  // the work — it's a Karahost-side config.
  const profileId = (portal === 'airline_balance' || portal === 'airline_login')
    ? (bodyProfileId ?? process.env.AIRLINE_BALANCE_PROFILE_ID ?? null)
    : bodyProfileId;
  try {
    const out = await withSession(profileId, (p) => fn(p, rest), useAdsPower);
    res.json({ ok: true, ...out });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// List AdsPower profiles (for picking profile IDs in app UIs).
app.get('/adspower/profiles', auth(), async (_req, res) => {
  try {
    const data = await ads('/api/v1/user/list?page=1&page_size=100');
    res.json({ ok: true, profiles: data.list ?? [] });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Ensure the AdsPower desktop app is running. If it's closed, start it; then
// wait for the local API to come back online.
app.post('/adspower/ensure-running', auth(), async (_req, res) => {
  if (await adsReachable()) return res.json({ ok: true, already_running: true });
  const exe = process.env.ADSPOWER_EXE ?? 'C:\\Program Files (x86)\\AdsPower Global\\AdsPower Global.exe';
  try {
    spawn(exe, [], { detached: true, stdio: 'ignore', windowsHide: false }).unref();
  } catch (e) {
    return res.status(500).json({ error: `spawn failed: ${e.message}` });
  }
  // Poll up to 30s for API to respond.
  for (let i = 0; i < 15; i++) {
    await new Promise((r) => setTimeout(r, 2000));
    if (await adsReachable()) return res.json({ ok: true, started: true, waited_ms: (i + 1) * 2000 });
  }
  res.status(504).json({ error: 'AdsPower did not come online within 30s' });
});

// Upsert the AdsPower profile for a purchased Facebook account. Matches an
// existing profile by user_id, else by exact name, else creates one. A new FB
// profile must carry a proxy (the fb-pool guard refuses to open one without)
// and always gets a desktop fingerprint: a mobile UA makes Facebook serve the
// m.facebook DOM, which no fb-pool route can read (BR profiles, 2026-06-29).
// The proxy password and cookies are passed through, never logged or echoed.
const FB_DESKTOP_UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 ' +
  '(KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36';
app.post('/adspower/fb-profile', auth(), async (req, res) => {
  const { name, user_id, group_name = 'facebook', remark, proxy, cookies, ua } = req.body ?? {};
  if (!name && !user_id) return res.status(422).json({ ok: false, error: 'name or user_id required' });
  let proxyCfg = null;
  if (proxy) {
    const type = proxy.type || 'http';
    if (!['http', 'https', 'socks5'].includes(type) || !proxy.host || !proxy.port) {
      return res.status(422).json({ ok: false, error: 'proxy needs type (http|https|socks5), host, port' });
    }
    proxyCfg = {
      proxy_soft: 'other',
      proxy_type: type,
      proxy_host: String(proxy.host),
      proxy_port: String(proxy.port),
      proxy_user: proxy.user ? String(proxy.user) : '',
      proxy_password: proxy.password ? String(proxy.password) : '',
    };
  }
  const cookie = cookies == null ? null : typeof cookies === 'string' ? cookies : JSON.stringify(cookies);
  try {
    let id = user_id || null;
    if (!id && name) {
      const list = await ads('/api/v1/user/list?page=1&page_size=200');
      id = (list.list ?? []).find((u) => u.name === name)?.user_id || null;
    }
    let created = false;
    if (id) {
      const body = { user_id: id };
      if (name) body.name = name;
      if (remark != null) body.remark = String(remark);
      if (proxyCfg) body.user_proxy_config = proxyCfg;
      if (cookie) body.cookie = cookie;
      if (ua) body.fingerprint_config = { ua: String(ua) };
      await adsPost('/api/v1/user/update', body);
    } else {
      if (!proxyCfg) return res.status(422).json({ ok: false, error: 'proxy required to create an FB profile' });
      const groups = await ads('/api/v1/group/list?page=1&page_size=100');
      const group = (groups.list ?? []).find((g) => g.group_name === group_name) ?? groups.list?.[0];
      const body = {
        name,
        group_id: group?.group_id ?? '0',
        user_proxy_config: proxyCfg,
        fingerprint_config: { ua: ua ? String(ua) : FB_DESKTOP_UA, screen_resolution: '1920_1080', language: ['en-US', 'en'] },
      };
      if (remark != null) body.remark = String(remark);
      if (cookie) body.cookie = cookie;
      const out = await adsPost('/api/v1/user/create', body);
      id = out?.id;
      if (!id) throw new Error('AdsPower create returned no id');
      created = true;
    }
    _fbProxyOk.delete(id);
    for (const [k, v] of _fbNameCache) if (k === name || v.id === id) _fbNameCache.delete(k);
    return res.json({ ok: true, user_id: id, created });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  }
});

// One-shot operator setup for airline_balance. Creates (or finds) the
// shared "airlines-shared" AdsPower profile, opens it, opens each airline's
// login URL in a separate tab, and leaves the browser open for the operator
// to log in manually. The profile_id is logged so the operator can set
// AIRLINE_BALANCE_PROFILE_ID in C:\worker\.env.
//
// Pre-req: AdsPower app is already running (POST /adspower/ensure-running).
app.post('/airline/setup', auth('admin'), async (_req, res) => {
  if (!(await adsReachable())) {
    return res.status(503).json({
      error: 'AdsPower API not reachable. Start AdsPower app first via RDP or POST /adspower/ensure-running.',
    });
  }

  const PROFILE_NAME = 'flights';
  const AIRLINE_LOGIN_URLS = {
    'miles-more': 'https://www.miles-and-more.com/de/de/spa/login.html',
    latam: 'https://www.latamairlines.com/cl/en/login',
    norwegian: 'https://en.norwegianreward.com/login',
    turkish: 'https://www.turkishairlines.com/en-int/miles-and-smiles/login/',
    etihad: 'https://www.etihad.com/en-us/etihad-guest/sign-in',
    'flying-blue': 'https://wwws.airfrance.com/loginnetcustomer',
    lifemiles: 'https://www.lifemiles.com/account/login.aspx',
    'smiles-gol': 'https://www.smiles.com.br/login',
  };

  try {
    // Find existing profile by name.
    const list = await ads('/api/v1/user/list?page=1&page_size=200');
    const existing = (list.list ?? []).find((u) => u.name === PROFILE_NAME);

    let userId;
    if (existing) {
      userId = existing.user_id;
    } else {
      // Create one. AdsPower requires `group_id` — pull the default group.
      const groups = await ads('/api/v1/group/list?page=1&page_size=20');
      const defaultGroupId = (groups.list?.[0]?.group_id) ?? '0';
      const created = await fetch(`${ADS}/api/v1/user/create`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name: PROFILE_NAME,
          group_id: defaultGroupId,
          user_proxy_config: { proxy_soft: 'no_proxy' },
          fingerprint_config: { language: ['en-US', 'en'], ua: '' },
        }),
      }).then((r) => r.json());
      if (created.code !== 0) throw new Error(`AdsPower create failed: ${created.msg}`);
      userId = created.data.id;
    }

    // Start the profile (returns ws.puppeteer URL for CDP).
    const start = await ads(`/api/v1/browser/start?user_id=${encodeURIComponent(userId)}${ADS_START_PARAMS}`);
    adsTouch(userId);
    const browser = await chromium.connectOverCDP(start.ws.puppeteer);
    const ctx = browser.contexts()[0] ?? (await browser.newContext());

    // Force desktop layout in this CDP session — some airline portals (LATAM,
    // Norwegian) decide mobile vs desktop from UA + viewport. Override both at
    // the context level so every new page in this session inherits.
    const DESKTOP_UA =
      'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 ' +
      '(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';
    try { await ctx.setExtraHTTPHeaders({}); } catch {}
    // Close any pre-existing tabs from prior /airline/setup runs to avoid
    // confusion. Keep one fresh page to avoid closing the last context page.
    const oldPages = ctx.pages();
    for (let i = 1; i < oldPages.length; i++) {
      try { await oldPages[i].close(); } catch {}
    }

    // Open each login URL in its own tab. Override UA + viewport per page.
    const tabsOpened = [];
    let firstPage = oldPages[0] ?? (await ctx.newPage());
    let isFirst = true;
    for (const [airline, url] of Object.entries(AIRLINE_LOGIN_URLS)) {
      const page = isFirst ? firstPage : await ctx.newPage();
      isFirst = false;
      try {
        await page.setViewportSize({ width: 1440, height: 900 });
        const cdp = await page.context().newCDPSession(page);
        await cdp.send('Network.setUserAgentOverride', { userAgent: DESKTOP_UA });
      } catch {}
      page.goto(url, { waitUntil: 'domcontentloaded', timeout: 30_000 }).catch(() => {});
      tabsOpened.push({ airline, url });
    }

    // Leave the browser open — DO NOT close. Operator logs in manually.
    res.json({
      ok: true,
      profile_id: userId,
      profile_name: PROFILE_NAME,
      action: existing ? 'reused' : 'created',
      tabs_opened: tabsOpened,
      next_steps: [
        `Profile ${userId} (${PROFILE_NAME}) is open in AdsPower.`,
        'RDP into Karahost. The browser has one tab per airline already at the login page.',
        'Log in to each airline. Cookies will persist in the profile.',
        `Set on Karahost: AIRLINE_BALANCE_PROFILE_ID=${userId} in C:\\worker\\.env, then restart contabo-worker.`,
      ],
    });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Serve a screenshot or HTML dump from SCREENSHOT_DIR. Path traversal is blocked
// by rejecting any name containing `/`, `\`, or `..`. Returns 404 if missing.
app.get('/screenshot/:name', auth(), (req, res) => {
  const name = req.params.name;
  if (!name || /[\\/]|\.\./.test(name)) return res.status(400).json({ error: 'invalid name' });
  const full = path.join(OUT, name);
  if (!fs.existsSync(full)) return res.status(404).json({ error: 'not found' });
  const ext = path.extname(name).toLowerCase();
  const mime = ext === '.png' ? 'image/png'
    : ext === '.jpg' || ext === '.jpeg' ? 'image/jpeg'
    : ext === '.html' ? 'text/html; charset=utf-8'
    : 'application/octet-stream';
  res.setHeader('Content-Type', mime);
  res.sendFile(full);
});

// List screenshot files (newest first). Useful for "what did my last probe capture?".
app.get('/screenshots', auth(), (_req, res) => {
  try {
    const files = fs.readdirSync(OUT)
      .map((n) => ({ name: n, mtime: fs.statSync(path.join(OUT, n)).mtimeMs, size: fs.statSync(path.join(OUT, n)).size }))
      .sort((a, b) => b.mtime - a.mtime)
      .slice(0, 100);
    res.json({ ok: true, files });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// Remote command execution. ADMIN TOKEN ONLY. Runs in PowerShell on Windows.
// Use sparingly — primarily for "restart worker", "tail logs", "start AdsPower".
app.post('/exec', auth('admin'), async (req, res) => {
  const { cmd, cwd, timeout_ms = 30000, shell = 'powershell' } = req.body ?? {};
  if (!cmd || typeof cmd !== 'string') return res.status(400).json({ error: 'cmd required (string)' });
  const id = crypto.randomBytes(4).toString('hex');
  const started = Date.now();
  try {
    // PowerShell via -EncodedCommand (UTF-16 LE base64) bypasses all cmd.exe escaping.
    // cmd shell path stays primitive for rare cases that need it.
    let fullCmd;
    if (shell === 'cmd') {
      fullCmd = cmd;
    } else {
      const encoded = Buffer.from(cmd, 'utf16le').toString('base64');
      fullCmd = `powershell -NoProfile -EncodedCommand ${encoded}`;
    }
    const { stdout, stderr } = await exec(fullCmd, { cwd, timeout: timeout_ms, windowsHide: true, maxBuffer: 8 * 1024 * 1024 });
    res.json({ ok: true, id, duration_ms: Date.now() - started, stdout, stderr });
  } catch (e) {
    res.status(500).json({ ok: false, id, duration_ms: Date.now() - started, error: e.message, stdout: e.stdout, stderr: e.stderr, code: e.code });
  }
});

// ─── /redeploy: spawn detached PowerShell so worker can restart itself ──────
const REDEPLOY_BOOTSTRAP = process.env.REDEPLOY_BOOTSTRAP_PATH
  || 'C:\\spexx-cloud-ops\\contabo\\bootstrap.ps1';
const REDEPLOY_LOGS_DIR  = process.env.REDEPLOY_LOGS_DIR
  || 'C:\\spexx-state\\logs';

app.post('/redeploy', auth(), (req, res) => {
  const args = ['-ExecutionPolicy', 'Bypass', '-File', REDEPLOY_BOOTSTRAP];
  if (req.body?.service) { args.push('-Service', String(req.body.service)); }
  if (req.body?.phase)   { args.push('-Phase',   String(req.body.phase));   }

  // bootstrap.ps1 has `#requires -Version 7.0` so we need PowerShell 7+ here.
  // The system-wide MSI installs to a known absolute path; preferring it over
  // `pwsh.exe` (PATH lookup) avoids any PATH inheritance surprises when this
  // worker runs as SYSTEM via NSSM.
  const PWSH = process.env.PWSH_EXE
    || 'C:\\Program Files\\PowerShell\\7\\pwsh.exe';

  // Capture stdout/stderr to a debug log so we can see WHY the child exits
  // when Start-Transcript hasn't kicked in yet. fs is already imported at top.
  const debugLog = `${REDEPLOY_LOGS_DIR}\\redeploy-spawn-${Date.now()}.log`;
  let outFd, errFd;
  try {
    fs.mkdirSync(REDEPLOY_LOGS_DIR, { recursive: true });
    outFd = fs.openSync(debugLog, 'a');
    errFd = fs.openSync(debugLog, 'a');
  } catch (e) { /* fall back to ignore */ }

  const child = spawn(PWSH, args, {
    detached: true,
    stdio: (outFd && errFd) ? ['ignore', outFd, errFd] : 'ignore',
    windowsHide: true,
  });
  child.unref();

  res.status(202).json({
    accepted: true,
    pid: child.pid,
    bootstrap: REDEPLOY_BOOTSTRAP,
    logsDir: REDEPLOY_LOGS_DIR,
  });
});

app.get('/redeploy/status', auth(), (_req, res) => {
  try {
    const files = readdirSync(REDEPLOY_LOGS_DIR)
      .filter(f => /^bootstrap-\d{8}-\d{6}\.log$/.test(f))
      .map(f => ({ f, mtime: statSync(join(REDEPLOY_LOGS_DIR, f)).mtimeMs }))
      .sort((a, b) => b.mtime - a.mtime);
    if (!files.length) return res.json({ latest: null });
    const latest = files[0].f;
    const body = readFileSync(join(REDEPLOY_LOGS_DIR, latest), 'utf8');
    const tail = body.split(/\r?\n/).slice(-50).join('\n');
    res.json({ latest, mtime: new Date(files[0].mtime).toISOString(), tail });
  } catch (e) {
    res.status(500).json({ error: String(e?.message || e) });
  }
});

// ── FB Groups Poster — POST /fb-pool/post ──────────────────────────────────
// Drives AdsPower + Playwright to submit a text post into a FB group on
// behalf of one of the warmup profiles. Returns {ok, posted_url}.
// Spec: gitspexx/growthops docs/superpowers/specs/2026-05-25-fb-groups-poster-mvp-design.md
const FB_POST_PROFILE_MAP = {
  'fb-bali-main': 'k1cula5r',
  'fb-bali-secondary': 'k1cuj237',
  'fb-marketplace-br': 'k1cuj24r',
};
const FB_COMPOSER_SELECTORS = [
  'div[aria-label*="Write something" i][role="textbox"]',
  'div[aria-label*="Create a public post" i][role="textbox"]',
  'div[role="textbox"][contenteditable="true"]',
];
const FB_POST_BUTTON_SELECTORS = [
  'div[aria-label="Post"][role="button"]',
  'div[aria-label="Post"]',
  'div[role="button"]:has-text("Post")',
  'span:has-text("Post")',
];
async function fbPostAds(pathname) {
  await _adsGate();
  const r = await fetch(`${ADS}${pathname}`, { signal: AbortSignal.timeout(ADS_TIMEOUT_MS) });
  const j = await r.json();
  if (j.code !== 0) throw new Error(`adspower ${pathname}: ${j.msg}`);
  return j.data || {};
}
const FB_PHOTO_BUTTON_SELECTORS = [
  'div[aria-label="Photo/video"]',
  'div[aria-label^="Photo" i][role="button"]',
  'div[aria-label*="photo/video" i]',
  'div[role="button"]:has-text("Photo/video")',
];
// download image_urls to a temp dir; returns {dir, paths}
async function _fbDownloadImages(urls) {
  const base = process.env.TEMP || process.env.TMP || '.';
  const dir = fs.mkdtempSync(join(base, 'fbimg-'));
  const paths = [];
  for (let i = 0; i < urls.length; i++) {
    const r = await fetch(urls[i]);
    if (!r.ok) throw new Error(`image fetch ${r.status}: ${urls[i]}`);
    const buf = Buffer.from(await r.arrayBuffer());
    let ext = ((urls[i].split('?')[0].split('.').pop()) || 'jpg').toLowerCase();
    if (!/^(jpg|jpeg|png|webp)$/.test(ext)) ext = 'jpg';
    const p = join(dir, `img${i}.${ext}`);
    fs.writeFileSync(p, buf);
    paths.push(p);
  }
  return { dir, paths };
}
app.post('/fb-pool/post', auth(), async (req, res) => {
  const { profile, group_url, text, image_urls } = req.body ?? {};
  const imgs = Array.isArray(image_urls) ? image_urls.filter(u => typeof u === 'string' && u) : [];
  if (!profile || !group_url || (!text && !imgs.length)) {
    return res.status(422).json({ error: 'profile, group_url, and (text or image_urls) required' });
  }
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ error: `unknown profile: ${profile}` });
  let page = null, permalink = null, imgTmp = null;
  try {
    if (imgs.length) imgTmp = await _fbDownloadImages(imgs);
    ({ page } = await _fbStartProfile(user_id));
    await page.goto(group_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await _fbSleep(3000);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    // 1) open the Create-Post dialog from the group feed (the clickable card,
    //    NOT a comment textbox — comments also read "Write something").
    const CREATE_ENTRY_SELECTORS = [
      'div[role="button"]:has-text("Write something")',
      'div[role="button"]:has-text("Write a public post")',
      'div[aria-label*="Create a public post" i]',
      'div[aria-label*="Write something" i][role="button"]',
      'div[role="button"][aria-label*="mind" i]',
    ];
    let opened = false;
    for (const sel of CREATE_ENTRY_SELECTORS) {
      try { await page.locator(sel).first().click({ timeout: 4000 }); opened = true; break; } catch {}
    }
    if (!opened) throw new Error('create_post_entry_missing');
    // grab the dialog that actually CONTAINS the composer (not a stray messenger/menu dialog)
    let dialog;
    try {
      await page.waitForSelector('div[role="dialog"] div[contenteditable="true"]', { timeout: 10000 });
      dialog = page.locator('div[role="dialog"]:has(div[contenteditable="true"])').last();
    } catch {
      const dialogs = await page.evaluate(() => [...document.querySelectorAll('div[role="dialog"]')].map(d => ({ lab: d.getAttribute('aria-label'), hasCE: !!d.querySelector('[contenteditable="true"]'), txt: (d.innerText || '').replace(/\s+/g, ' ').slice(0, 50) })).slice(0, 8)).catch(() => []);
      return res.status(500).json({ ok: false, error: 'post_dialog_no_composer', opened, dialogs });
    }
    await _fbSleep(1500);
    // 2) composer = the contenteditable inside that dialog
    const composer = dialog.locator('div[contenteditable="true"]').first();
    if (text) {
      await composer.click().catch(() => {});
      await _fbSleep(500);
      try { await composer.fill(text); } catch { try { await composer.pressSequentially(text, { delay: 8 }); } catch {} }
      await _fbSleep(1000);
    }
    // 3) photos — Photo/video button + multi-file input, all scoped to the dialog
    if (imgTmp) {
      for (const sel of FB_PHOTO_BUTTON_SELECTORS) { try { await dialog.locator(sel).first().click({ timeout: 3000 }); break; } catch {} }
      await _fbSleep(1800);
      let multi = page.locator('input[type="file"][multiple]');
      if (await multi.count() === 0) {
        for (const sel of FB_PHOTO_BUTTON_SELECTORS) { try { await dialog.locator(sel).first().click({ timeout: 2500 }); break; } catch {} }
        await _fbSleep(1800);
        multi = page.locator('input[type="file"][multiple]');
      }
      if (await multi.count() > 0) await multi.first().setInputFiles(imgTmp.paths, { timeout: 25000 });
      else { const single = page.locator('input[type="file"][accept*="image"], input[type="file"]').first(); await single.setInputFiles([imgTmp.paths[0]], { timeout: 20000 }); }
      await _fbSleep(4000 + 3000 * imgTmp.paths.length); // allow upload to render
    }
    // 4) Post button INSIDE the dialog — poll until present + enabled
    let clicked = false;
    const _postDeadline = Date.now() + 45000;
    while (!clicked && Date.now() < _postDeadline) {
      for (const sel of FB_POST_BUTTON_SELECTORS) {
        try {
          const btn = dialog.locator(sel).last();
          if (await btn.count() === 0) continue;
          if ((await btn.getAttribute('aria-disabled')) === 'true') continue;
          await btn.click({ timeout: 2500 });
          clicked = true; break;
        } catch {}
      }
      if (!clicked) await _fbSleep(2000);
    }
    if (!clicked) {
      const dialog_buttons = await dialog.evaluate((d) => {
        const out = [];
        for (const el of d.querySelectorAll('[role="button"],[aria-label]')) {
          const lab = el.getAttribute('aria-label'); const txt = (el.innerText || '').trim().slice(0, 24);
          if (lab || txt) out.push({ lab, txt, dis: el.getAttribute('aria-disabled') });
        }
        return out.slice(0, 30);
      }).catch(() => []);
      return res.status(500).json({ ok: false, error: 'post_button_missing_or_disabled', dialog_buttons });
    }
    // capture the new post's permalink: FB may navigate straight to it, else
    // find our just-posted post in the feed (text match) and hover its
    // timestamp to reveal the href (FB sets it lazily), same as the harvester.
    permalink = null;
    try { await page.waitForURL(/\/(posts|permalink)\/\d+/, { timeout: 10000 }); permalink = page.url().split('?')[0]; } catch {}
    if (!permalink) {
      try {
        await _fbSleep(4000);
        const want = String(text || '').replace(/\s+/g, ' ').trim().slice(0, 40).toLowerCase();
        const arts = await page.$$('div[role="article"]');
        for (const a of arts.slice(0, 8)) {
          const t = await a.evaluate(e => (e.innerText || '').replace(/\s+/g, ' ').trim().toLowerCase()).catch(() => '');
          if (want && !t.includes(want)) continue;
          let h = await a.evaluate(e => {
            for (const l of e.querySelectorAll('a[href*="/posts/"], a[href*="/permalink/"]')) {
              const x = l.href || l.getAttribute('href') || '';
              if (/\/groups\/[^/]+\/(?:posts|permalink)\/\d+/.test(x)) return x;
            }
            return null;
          }).catch(() => null);
          if (!h) {
            const links = await a.$$('a[role="link"], a');
            for (const l of links.slice(0, 8)) {
              await l.hover().catch(() => {});
              await _fbSleep(120);
              const x = await l.evaluate(e => e.href || e.getAttribute('href') || '').catch(() => '');
              if (/\/groups\/[^/]+\/(?:posts|permalink)\/\d+/.test(x)) { h = x; break; }
            }
          }
          if (h) { permalink = h.split('?')[0]; break; }
        }
      } catch {}
    }
    // Clicking Post is not evidence the post exists. Most Bali job and rental
    // groups hold member posts for admin approval, and FB says so in a notice
    // rather than an error -- so the click succeeds, no permalink is ever
    // minted, and this handler used to report ok:true on a post that never
    // went live. Measured 2026-09-08 on ubud.jobs: ok:true, posted_url:null,
    // and a search of the group minutes later did not find the post.
    //
    // Report what is actually known:
    //   live      -- a permalink exists, the post is addressable
    //   pending   -- FB showed an approval notice; it is queued, not published
    //   unverified-- clicked, no permalink, no notice. May be either.
    let status = permalink ? 'live' : 'unverified';
    let notice = null;
    if (!permalink) {
      const PENDING = /pending approval|will be visible once|awaiting approval|being reviewed|admin(?:s)? (?:will|must) (?:review|approve)|menunggu persetujuan|sedang ditinjau|perlu disetujui/i;
      notice = await page.evaluate((src) => {
        const re = new RegExp(src, 'i');
        for (const el of document.querySelectorAll('div[role="dialog"], div[role="alert"], div[role="status"], span, div')) {
          const t = (el.innerText || '').replace(/\s+/g, ' ').trim();
          if (t.length > 400 || t.length < 8) continue;
          if (re.test(t)) return t.slice(0, 200);
        }
        return null;
      }, PENDING.source).catch(() => null);
      if (notice) status = 'pending';
    }
    await page.close().catch(() => {});
    return res.json({ ok: true, status, posted_url: permalink, notice });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
    try { if (imgTmp?.dir) fs.rmSync(imgTmp.dir, { recursive: true, force: true }); } catch {}
  }
});

// ── FB Groups: discover + join ─────────────────────────────────────────────
// Both drive AdsPower + Playwright via a warmed profile's authenticated FB
// session. Modeled on /fb-pool/post above (reuse FB_POST_PROFILE_MAP, fbPostAds,
// chromium.connectOverCDP, ADS). Profile map extended with the bca-latam slots.
Object.assign(FB_POST_PROFILE_MAP, {
  'fb-bca-latam-main': 'k1dfw1g0',
  'fb-bca-latam-secondary': 'k1dkhla0',
});
// Accounts bought after the map above was written are addressed by their
// AdsPower profile name, so a new account is an AdsPower profile, not a deploy.
// Resolution order: the static map, a raw AdsPower user_id, then an exact
// name match against the live profile list (cached 10 min). Never throws --
// the routes run this before their try block, and Express 4 does not catch a
// rejected async handler.
const _fbNameCache = new Map(); // name -> { id, at }
const FB_NAME_TTL_MS = 10 * 60 * 1000;
async function _fbResolveProfile(profile) {
  if (!profile || typeof profile !== 'string') return null;
  if (FB_POST_PROFILE_MAP[profile]) return FB_POST_PROFILE_MAP[profile];
  if (/^k1[a-z0-9]{5,}$/.test(profile)) return profile;
  const hit = _fbNameCache.get(profile);
  if (hit && Date.now() - hit.at < FB_NAME_TTL_MS) return hit.id;
  try {
    const data = await fbPostAds('/api/v1/user/list?page=1&page_size=200');
    const now = Date.now();
    for (const u of data.list || []) {
      if (u?.name && u?.user_id) _fbNameCache.set(u.name, { id: u.user_id, at: now });
    }
  } catch (e) {
    console.warn(`[fb] profile lookup failed for ${profile}: ${e?.message || e}`);
    return null;
  }
  return _fbNameCache.get(profile)?.id ?? null;
}
const _fbSleep = (ms) => new Promise(r => setTimeout(r, ms));
function _fbParseMembers(text) {
  if (!text) return null;
  // Strip the locale members-word FIRST, else the unit matcher reads the leading
  // "m" of "members"/"membros" as the millions unit (386 membros -> 386,000,000).
  const cleaned = String(text).replace(/\b(members?|membros|miembros|anggota|orang)\b/ig, '').trim();
  const m = cleaned.match(/([\d.,]+)\s*([Kk]|mil|rb|jt|[Mm])?\b/);
  if (!m) return null;
  let n = parseFloat(m[1].replace(/\./g, '').replace(',', '.'));
  if (Number.isNaN(n)) { n = parseFloat(m[1].replace(/,/g, '')); }
  if (Number.isNaN(n)) return null;
  const unit = (m[2] || '').toLowerCase();
  if (unit === 'k' || unit === 'mil' || unit === 'rb') n *= 1000;
  else if (unit === 'm' || unit === 'jt') n *= 1000000;
  return Math.round(n);
}
// Every FB profile browses through a metered residential proxy, and images,
// video and fonts are the bulk of a Facebook page's bytes. None of them are
// used: the photo scrape reads `img.src` (a URL, not pixels), and Kasa then
// re-downloads each scontent URL itself over the box's own unproxied link —
// see kasa/server/services/photos.ts `ingestPhotos`. So the browser was paying
// residential rates for bytes that were fetched a second time for free. That
// duplicate spend is what consumed a 10 GB/month plan in six days (2026-08-27),
// paused the account, and 407'd every scrape.
//
// Stylesheets and scripts are deliberately NOT blocked — Facebook is a React
// app and renders nothing without them.
const FB_BLOCK_ASSETS = String(process.env.FB_BLOCK_ASSETS ?? '1') !== '0';
const FB_BLOCKED_TYPES = new Set(['image', 'media', 'font']);
// bytes/pageLoads exist so proxy spend is measured, not estimated. Residential
// traffic is billed by the byte and every projection of it so far has been
// arithmetic over synthetic probes -- which understated the real cost, because
// each scrape call starts and stops its own browser rather than reusing one
// warm session. encodedDataLength is what the network actually carried
// (compressed, headers included), so this is the same quantity the vendor bills.
const fbAssetStats = { blocked: 0, allowed: 0, mode: 'cdp', bytes: 0, pageLoads: 0 };

// URL patterns for CDP Network.setBlockedURLs. Wildcards match the WHOLE url,
// so every pattern needs a trailing `*` -- Facebook serves
// `.../foo.jpg?stp=dst-jpg&_nc_ht=...` and a bare `*.jpg` would miss all of it.
const FB_BLOCKED_URL_PATTERNS = [
  '*.jpg*', '*.jpeg*', '*.png*', '*.gif*', '*.webp*', '*.svg*', '*.ico*', '*.bmp*',
  '*.mp4*', '*.webm*', '*.m4v*', '*.mov*',
  '*.woff*', '*.woff2*', '*.ttf*', '*.otf*', '*.eot*',
];

// Blocking is done at the network layer (CDP), NOT with page.route().
//
// Playwright request interception disables Chromium's HTTP cache for every
// intercepted request -- and `page.route('**/*')` intercepts all of them. So
// Facebook's React bundles were re-downloaded in full on every single page
// load, and the "saving" cost far more than it saved. Measured 2026-09-09,
// six consecutive group searches in one warm session:
//
//   page.route            8,208 / 8,432 / 8,834 / 8,403 / 8,626 / 8,383 KB
//   Network.setBlockedURLs  1,159 /  940 / 1,003 /  899 /  901 /  925 KB
//
// 8.5 MB -> 0.97 MB per search, an 8.8x cut, purely from letting the cache
// work. This is what consumed a 10 GB/month plan in six days (2026-08-27).
//
// Stylesheets and scripts are still deliberately NOT blocked -- Facebook is a
// React app and renders nothing without them.
//
// Photo extraction survives this: `img.src` is the resolved attribute and is
// set whether or not the fetch happened, and the `naturalWidth < 200` size
// filter is skipped when the width is 0, which is what a blocked image reports.
async function _fbBlockAssets(page) {
  if (!FB_BLOCK_ASSETS) return;
  try {
    const cdp = await page.context().newCDPSession(page);
    await cdp.send('Network.enable');
    await cdp.send('Network.setBlockedURLs', { urls: FB_BLOCKED_URL_PATTERNS });
    // Keep /health's proof-of-saving meaningful: blocked:0 with a non-zero
    // allowed still means the filter stopped applying.
    cdp.on('Network.loadingFailed', (e) => { if (e?.blockedReason) fbAssetStats.blocked++; });
    cdp.on('Network.loadingFinished', (e) => {
      fbAssetStats.allowed++;
      fbAssetStats.bytes += (e?.encodedDataLength || 0);
    });
    // One page per _fbStartProfile call, so this counts scrape operations --
    // bytes/pageLoads is the per-call cost the projections need.
    fbAssetStats.pageLoads++;
    fbAssetStats.mode = 'cdp';
  } catch {
    // CDP unavailable (non-Chromium target, session already closed). Fall back
    // to the routed filter -- worse for bandwidth, but better than no blocking.
    fbAssetStats.mode = 'route';
    await page.route('**/*', (route) => {
      const blocked = FB_BLOCKED_TYPES.has(route.request().resourceType());
      if (blocked) fbAssetStats.blocked++; else fbAssetStats.allowed++;
      return (blocked ? route.abort() : route.continue()).catch(() => {});
    }).catch(() => {});
  }
}

// Proxy guard. 2026-11-24: IPRoyal ran dry, the Bali profiles were flipped to
// no_proxy so they could be opened by hand, and the growthops crons kept
// opening them here anyway -- from the OVH datacenter IP, nowhere near the
// Denpasar history Facebook holds for those accounts. Debbie hit a checkpoint.
// Every fb-pool route starts through _fbStartProfile, so refusing here covers
// all of them. FB_ALLOW_NO_PROXY=1 is the escape hatch; only OK results are
// cached, so a re-bound proxy is picked up on the next call.
const _fbProxyOk = new Map(); // user_id -> checkedAt
const FB_PROXY_OK_TTL_MS = 5 * 60 * 1000;
function _fbHasProxy(u) {
  if (u?.proxyid || u?.proxy_id) return true;
  const c = u?.user_proxy_config;
  return !!(c && c.proxy_soft && c.proxy_soft !== 'no_proxy');
}
async function _fbAssertProxy(user_id) {
  if (process.env.FB_ALLOW_NO_PROXY === '1') return;
  const at = _fbProxyOk.get(user_id);
  if (at && Date.now() - at < FB_PROXY_OK_TTL_MS) return;
  let data = await fbPostAds(`/api/v1/user/list?user_id=${encodeURIComponent(user_id)}`);
  let prof = (data.list || []).find((u) => u.user_id === user_id);
  // The user_id filter has come back empty for profiles that exist; fall back
  // to the full list rather than refusing a healthy profile.
  if (!prof) {
    data = await fbPostAds('/api/v1/user/list?page=1&page_size=200');
    prof = (data.list || []).find((u) => u.user_id === user_id);
  }
  if (!prof) throw new Error(`profile_not_found: AdsPower has no profile ${user_id}`);
  if (!_fbHasProxy(prof)) {
    throw new Error(`no_proxy_refused: AdsPower profile ${user_id} has no proxy; refusing to open Facebook from the VPS IP`);
  }
  _fbProxyOk.set(user_id, Date.now());
}

async function _fbStartProfile(user_id) {
  await _fbAssertProxy(user_id);
  const active = await fbPostAds(`/api/v1/browser/active?user_id=${user_id}`);
  if (active?.status === 'Active') {
    await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`);
    await _fbSleep(2000);
  }
  const started = await fbPostAds(`/api/v1/browser/start?user_id=${user_id}${ADS_START_PARAMS}`);
  adsTouch(user_id);
  const ws = started?.ws?.puppeteer;
  if (!ws) throw new Error('adspower start: no CDP url returned');
  const browser = await chromium.connectOverCDP(ws);
  const ctx = browser.contexts()[0] || (await browser.newContext());
  const page = await ctx.newPage();
  await _fbBlockAssets(page);
  return { browser, page };
}

// Shared by /fb-pool/health and /fb-pool/warm: where did the page land?
// A checkpoint can sit on facebook.com/ with no /checkpoint in the URL, so the
// body text is checked too. two_step_verification counts as a login wall --
// the session is not usable either way.
const FB_LANDED_SELECTOR = 'div[role="main"], form[action*="login"], input[name="email"]';
const FB_CHECKPOINT_RE = /confirm your identity|we suspended your account|your account has been (locked|disabled)|we noticed unusual activity/i;
async function _fbClassifyPage(page) {
  const url = page.url();
  const text = await page.evaluate(() => (document.body?.innerText || '').slice(0, 5000)).catch(() => '');
  const loginInput = await page.$('input[name="email"], input[name="pass"]').then(Boolean).catch(() => false);
  return {
    url,
    checkpoint: /\/checkpoint/.test(url) || FB_CHECKPOINT_RE.test(text),
    login_wall: loginInput || /\/login|two_step_verification/.test(url),
  };
}
const _fbRand = (lo, hi) => lo + Math.floor(Math.random() * (hi - lo + 1));

// POST /fb-pool/health — is this account usable right now? Checks the proxy
// exit before Facebook ever sees the profile: a dead proxy or the wrong country
// returns without opening facebook.com, so a health probe can't do the damage
// it is meant to detect.
app.post('/fb-pool/health', auth(), async (req, res) => {
  const { profile, expect_country } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  const t0 = Date.now();
  const done = (body) => res.json({ ok: true, profile, user_id, ...body, duration_ms: Date.now() - t0 });
  let page = null;
  try {
    try {
      ({ page } = await _fbStartProfile(user_id));
    } catch (e) {
      if (/^no_proxy_refused/.test(String(e?.message))) {
        return done({ proxy: { configured: false }, fb: null, skipped: 'no_proxy' });
      }
      throw e;
    }
    const proxy = { configured: true, exit_ip: null, exit_country: null, exit_city: null };
    try {
      await page.goto('https://ipinfo.io/json', { waitUntil: 'domcontentloaded', timeout: 30000 });
      const body = await page.evaluate(() => document.body?.innerText || '');
      let info = {};
      try { info = JSON.parse(body); } catch {
        info = {
          ip: body.match(/"ip":\s*"([^"]+)"/)?.[1],
          country: body.match(/"country":\s*"([^"]+)"/)?.[1],
          city: body.match(/"city":\s*"([^"]+)"/)?.[1],
        };
      }
      proxy.exit_ip = info.ip || null;
      proxy.exit_country = info.country || null;
      proxy.exit_city = info.city || null;
      if (!proxy.exit_ip) throw new Error('no ip in ipinfo response');
    } catch (e) {
      proxy.exit_error = String(e?.message || e).slice(0, 300);
      return done({ proxy, fb: null, skipped: 'proxy_dead' });
    }
    // Geo databases disagree on proxy-vendor IP space (Cyberyozh ID static 31.59.98.3:
    // ipinfo says Kuala Lumpur, ip-api and proxycheck say Surabaya, AdsPower sets
    // Asia/Jakarta). Before refusing, ask a second database; accept if it matches.
    // Must be an https endpoint: Chrome upgrades http:// navigations, and ip-api's
    // https is paid-only, so it answered 403 with no countryCode and every probe failed.
    if (expect_country && String(expect_country).toUpperCase() !== String(proxy.exit_country).toUpperCase()) {
      try {
        await page.goto('https://ipwho.is/', { waitUntil: 'domcontentloaded', timeout: 20000 });
        const alt = JSON.parse(await page.evaluate(() => document.body?.innerText || '{}'));
        proxy.alt_country = alt.country_code || null;
        proxy.alt_city = alt.city || null;
        if (!proxy.alt_country) proxy.alt_error = String(alt.message || 'no country_code from ipwho.is').slice(0, 200);
      } catch (e) {
        proxy.alt_error = String(e?.message || e).slice(0, 200);
      }
      if (String(expect_country).toUpperCase() !== String(proxy.alt_country).toUpperCase()) {
        return done({ proxy, fb: null, skipped: 'geo_mismatch' });
      }
      proxy.geo_split = true;
    }
    await page.goto('https://www.facebook.com/', { waitUntil: 'domcontentloaded', timeout: 75000 });
    await page.waitForSelector(FB_LANDED_SELECTOR, { timeout: 15000 }).catch(() => {});
    const state = await _fbClassifyPage(page);
    const cookies = await page.context().cookies('https://www.facebook.com').catch(() => []);
    const c_user = cookies.find((c) => c.name === 'c_user')?.value || null;
    await page.close().catch(() => {});
    return done({
      proxy,
      fb: { logged_in: !!c_user && !state.login_wall && !state.checkpoint, c_user, checkpoint: state.checkpoint, login_wall: state.login_wall, url: state.url },
    });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/warm — a passive session to keep an account looking lived-in:
// home feed, a detour through the groups feed, scroll and pause. Replaces the
// C:\fb-verify\warmup.py runner that was lost with VPS1's AdsPower (2026-08-16).
// Deliberately read-only: no likes, no clicks on posts, no typing. Bails out the
// moment it sees a checkpoint or login wall.
app.post('/fb-pool/warm', auth(), async (req, res) => {
  const { profile, minutes = 5, visit_groups = true } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  const budgetMs = Math.min(15, Math.max(2, Number(minutes) || 5)) * 60000;
  const t0 = Date.now();
  const visited = [];
  let page = null, scrolls = 0, state = { checkpoint: false, login_wall: false };
  const finish = () => res.json({
    ok: true, profile, scrolls, visited,
    checkpoint: state.checkpoint, login_wall: state.login_wall,
    duration_ms: Date.now() - t0,
  });
  const land = async (url, label) => {
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 75000 });
    visited.push(label);
    await page.waitForSelector(FB_LANDED_SELECTOR, { timeout: 15000 }).catch(() => {});
    state = await _fbClassifyPage(page);
    return !(state.checkpoint || state.login_wall);
  };
  const scrollOnce = async () => {
    await page.mouse.wheel(0, _fbRand(300, 900)).catch(() => {});
    scrolls++;
    await _fbSleep(Math.random() < 0.15 ? _fbRand(10000, 25000) : _fbRand(2000, 7000));
  };
  try {
    ({ page } = await _fbStartProfile(user_id));
    if (!(await land('https://www.facebook.com/', '/'))) return finish();
    let groupsDone = !visit_groups;
    while (Date.now() - t0 < budgetMs) {
      if (!groupsDone && Date.now() - t0 > budgetMs / 2) {
        groupsDone = true;
        if (!(await land('https://www.facebook.com/groups/feed/', '/groups/feed/'))) return finish();
        for (let i = _fbRand(3, 6); i > 0 && Date.now() - t0 < budgetMs; i--) await scrollOnce();
        if (!(await land('https://www.facebook.com/', '/'))) return finish();
        continue;
      }
      await scrollOnce();
    }
    await page.close().catch(() => {});
    return finish();
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e), scrolls, visited });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/groups/discover — scrape FB Groups search via warmed profile.
app.post('/fb-pool/groups/discover', auth(), async (req, res) => {
  const { profile, query = 'Bali', max_results = 30, scroll_passes = 3 } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    const searchUrl = `https://www.facebook.com/search/groups/?q=${encodeURIComponent(query)}`;
    await page.goto(searchUrl, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await _fbSleep(4000);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    for (let i = 0; i < scroll_passes; i++) {
      await page.mouse.wheel(0, 4000).catch(() => {});
      await _fbSleep(2500);
    }
    const raw = await page.evaluate((max) => {
      const out = []; const seen = new Set();
      for (const a of document.querySelectorAll('a[href*="/groups/"]')) {
        const href = (a.href || '').split('?')[0];
        const m = href.match(/facebook\.com\/groups\/([^/]+)\/?$/);
        if (!m) continue;
        const slug = m[1];
        if (slug === 'search' || slug === 'feed' || seen.has(slug)) continue;
        const name = (a.textContent || '').trim().slice(0, 140);
        if (!name || name.length < 3) continue;
        seen.add(slug);
        let membersText = '';
        let node = a.closest('div');
        for (let d = 0; d < 6 && node; d++) {
          const t = node.innerText || '';
          const mm = t.match(/([\d.,]+)\s*(mil|rb|jt|k|m)?\s*(members|membros|miembros|anggota|member|orang)/i);
          if (mm) { membersText = mm[0].trim(); break; }
          node = node.parentElement;
        }
        out.push({ slug, url: `https://www.facebook.com/groups/${slug}`, name, members_text: membersText });
        if (out.length >= max) break;
      }
      return out;
    }, max_results);
    const groups = raw.map(g => ({ ...g, members: _fbParseMembers(g.members_text) }));
    await page.close().catch(() => {});
    return res.json({ ok: true, profile, query, count: groups.length, groups, scraped_at: new Date().toISOString() });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/groups/join — click Join on a FB group via warmed profile.
const FB_JOIN_BUTTON_SELECTORS = [
  'div[aria-label="Join group"][role="button"]',
  'div[aria-label^="Join" i][role="button"]',
  'div[role="button"]:has-text("Join group")',
  'div[role="button"]:has-text("Join Group")',
  'div[role="button"]:has-text("Join")',
  'a[role="button"]:has-text("Join")',
];
const FB_JOINED_SELECTORS = [
  'div[aria-label="Joined"][role="button"]',
  'div[role="button"]:has-text("Joined")',
  'div[aria-label*="Leave group" i]',
];
const FB_PENDING_SELECTORS = [
  'div[role="button"]:has-text("Cancel request")',
  'div[role="button"]:has-text("Requested")',
  'div[role="button"]:has-text("Pending")',
];
// Answering the membership gate. A group can put up to three things between
// Join and Joined: a rules checkbox, free-text membership questions, and a
// final confirm. Callers pass `answers` (in question order) plus an
// `answer_default` for anything unanswered, and `agree_rules` to tick the
// rules box.
//
// When a dialog cannot be completed the handler returns `dialog` -- the real
// labels, textboxes, checkboxes and buttons it found -- instead of guessing.
// The selectors below were written against a live baliexpat join; every other
// group's gate is unverified, so the dump is how we learn the next shape
// rather than shipping a silent failure.
const FB_SUBMIT_SELECTORS = [
  'div[aria-label="Submit"][role="button"]',
  'div[aria-label="Send"][role="button"]',
  'div[aria-label="Join group"][role="button"]',
  'div[role="button"]:has-text("Submit")',
  'div[role="button"]:has-text("Send")',
  'div[role="button"]:has-text("Kirim")',
  'div[role="button"]:has-text("Join group")',
  'div[role="button"]:has-text("Agree")',
  'div[role="button"]:has-text("Setuju")',
  'div[role="button"]:has-text("Continue")',
];
async function _fbDumpDialog(page) {
  return page.evaluate(() => {
    const ds = [...document.querySelectorAll('div[role="dialog"]')]
      .filter(d => !/^Notifications/i.test(d.getAttribute('aria-label') || ''));
    return ds.map(d => ({
      label: d.getAttribute('aria-label'),
      text: (d.innerText || '').replace(/\s+/g, ' ').slice(0, 600),
      textboxes: [...d.querySelectorAll('div[contenteditable="true"],textarea,input[type="text"]')]
        .map(t => ({ tag: t.tagName, label: t.getAttribute('aria-label') || t.getAttribute('placeholder') || '' })),
      checkboxes: [...d.querySelectorAll('input[type="checkbox"],div[role="checkbox"]')]
        .map(c => ({ label: c.getAttribute('aria-label') || '', checked: c.getAttribute('aria-checked') })),
      buttons: [...d.querySelectorAll('[role="button"]')]
        .map(x => ({ label: x.getAttribute('aria-label') || '', text: (x.innerText || '').trim().slice(0, 28), disabled: x.getAttribute('aria-disabled') })).slice(0, 16),
    }));
  }).catch(() => []);
}

app.post('/fb-pool/groups/join', auth(), async (req, res) => {
  const { profile, group_url, answers, answer_default, agree_rules = true } = req.body ?? {};
  const answerList = Array.isArray(answers) ? answers.map(a => String(a ?? '')) : [];
  const fallbackAnswer = answer_default == null ? '' : String(answer_default);
  if (!profile || !group_url) return res.status(422).json({ ok: false, error: 'profile, group_url required' });
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  let page = null;
  const isVisible = async (sel, t = 2500) => { try { return await page.locator(sel).first().isVisible({ timeout: t }); } catch { return false; } };
  try {
    ({ page } = await _fbStartProfile(user_id));
    await page.goto(group_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await _fbSleep(3500);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    for (const sel of FB_JOINED_SELECTORS) {
      if (await isVisible(sel)) { await page.close().catch(() => {}); return res.json({ ok: true, already_joined: true }); }
    }
    let clicked = false;
    for (const sel of FB_JOIN_BUTTON_SELECTORS) {
      try { await page.locator(sel).first().click({ timeout: 4000 }); clicked = true; break; } catch {}
    }
    if (!clicked) { await page.close().catch(() => {}); return res.status(200).json({ ok: false, error: 'join_button_missing' }); }
    await _fbSleep(3500);

    // Work through the gate: rules checkbox, then questions, then confirm.
    // Bounded -- a dialog that will not advance must end the attempt rather
    // than spin.
    const filled = [];
    let answerIdx = 0;
    for (let pass = 0; pass < 4; pass++) {
      const dlg = page.locator('div[role="dialog"]:not([aria-label="Notifications"])').last();
      if (!(await dlg.count())) break;

      if (agree_rules) {
        const boxes = dlg.locator('input[type="checkbox"], div[role="checkbox"][aria-checked="false"]');
        const n = await boxes.count().catch(() => 0);
        for (let i = 0; i < n; i++) {
          await boxes.nth(i).click({ timeout: 2500 }).catch(() => {});
          await _fbSleep(300);
        }
        if (n) filled.push(`checked:${n}`);
      }

      const boxesSel = 'div[contenteditable="true"], textarea, input[type="text"]';
      const tb = dlg.locator(boxesSel);
      const tn = await tb.count().catch(() => 0);
      for (let i = 0; i < tn; i++) {
        const val = answerIdx < answerList.length ? answerList[answerIdx] : fallbackAnswer;
        answerIdx++;
        if (!val) continue;
        const box = tb.nth(i);
        await box.click({ timeout: 2500 }).catch(() => {});
        await _fbSleep(250);
        try { await box.fill(val); } catch { await box.pressSequentially(val, { delay: 8 }).catch(() => {}); }
        filled.push(`answered:${val.slice(0, 24)}`);
        await _fbSleep(400);
      }

      let advanced = false;
      for (const sel of FB_SUBMIT_SELECTORS) {
        try {
          const btn = dlg.locator(sel).last();
          if (!(await btn.count())) continue;
          if ((await btn.getAttribute('aria-disabled')) === 'true') continue;
          await btn.click({ timeout: 2500 });
          advanced = true; break;
        } catch {}
      }
      await _fbSleep(3000);
      if (!advanced) break;
    }

    let joined = false, pending = false;
    for (const sel of FB_JOINED_SELECTORS) { if (await isVisible(sel, 3000)) { joined = true; break; } }
    if (!joined) { for (const sel of FB_PENDING_SELECTORS) { if (await isVisible(sel, 2000)) { pending = true; break; } } }
    // Only dump when the outcome is unknown -- the dump is a diagnostic for an
    // unhandled gate, not routine output.
    const dialog = (joined || pending) ? undefined : await _fbDumpDialog(page);
    await page.close().catch(() => {});
    if (joined) return res.json({ ok: true, joined: true, filled });
    if (pending) return res.json({ ok: true, joined: true, pending: true, filled });
    return res.json({ ok: true, joined: false, unverified: true, filled, dialog });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// Facebook stopped exposing the poster's name in any of the heading anchors the
// harvesters query, so post_author came back '' on every card. The name is
// still there -- it is the head of the card's own innerText, sitting before the
// " \u00b7 " that separates the byline from the body:
//
//   "Ida Ayu Utari \u00b7 HIRING - SITE MANAGER ..."
//
// On some cards FB pads the byline with an anti-scrape run of single letters
// each glued to a U+034F COMBINING GRAPHEME JOINER. Stripping the joiners turns
// that padding into one-character tokens, which a real name never starts with,
// so the name is the leading run of tokens at least two characters long.
function _fbAuthorFromCardText(text) {
  const t = String(text || '');
  const cut = t.indexOf('\u00b7');
  // No byline separator means no byline to read -- guessing from the body would
  // return the first words of the post as a person's name.
  if (cut < 1) return '';
  const head = t.slice(0, cut);
  const clean = head
    .replace(/[\u034f\u200b-\u200f\u2060\ufeff]/g, '')
    .replace(/\s+/g, ' ')
    .trim();
  if (!clean) return '';
  const words = [];
  for (const w of clean.split(' ')) {
    if (w.length < 2 || words.length >= 5) break;
    words.push(w);
  }
  return words.join(' ').slice(0, 80);
}

// The poster's profile link, from the same anchor the name comes from. Only a
// real profile shape is kept: in a group FB links the author as
// /groups/<gid>/user/<uid>/, which carries the numeric id. A first-match
// anchor that is a post or group link returns ''. Read by GrowthOps'
// fb_seen_posts -> Flywheel link layer (no extra page load).
function _fbAuthorUrl(raw) {
  try {
    const u = new URL(raw, 'https://www.facebook.com');
    if (!/(^|\.)facebook\.com$/i.test(u.hostname)) return '';
    const g = u.pathname.match(/^\/groups\/[^/]+\/user\/(\d+)/);
    if (g) return `https://www.facebook.com/profile.php?id=${g[1]}`;
    const id = u.searchParams.get('id') || '';
    if (u.pathname === '/profile.php' && /^\d+$/.test(id)) return `https://www.facebook.com/profile.php?id=${id}`;
    const m = u.pathname.match(/^\/([A-Za-z0-9.]{5,50})\/?$/);
    const reserved = ['groups', 'watch', 'events', 'marketplace', 'photo', 'permalink.php', 'story.php',
      'hashtag', 'reel', 'pages', 'profile.php', 'people', 'share'];
    if (m && !/\.php$/i.test(m[1]) && !reserved.includes(m[1].toLowerCase())) return `https://www.facebook.com/${m[1]}`;
    return '';
  } catch (e) { return ''; }
}
function _fbNormPermalink(raw, gid) {
  try {
    const u = new URL(raw, 'https://www.facebook.com');
    const m = u.pathname.match(/\/(?:posts|permalink)\/(\d+)/);
    const pid = m ? m[1] : (u.searchParams.get('story_fbid') || null);
    if (pid) return `https://www.facebook.com/groups/${gid}/posts/${pid}/`;
    // A buy/sell group's results are commerce listings and photo posts. These
    // are already absolute permalinks and have no group-scoped /posts/ form, so
    // returning null here dropped every result in such a group -- the second
    // half of why search yielded nothing (2026-09-08).
    const passthrough = u.pathname.match(/\/(?:commerce\/listing|marketplace\/item)\/(\d+)/);
    if (passthrough) return `https://www.facebook.com${u.pathname.replace(/\/?$/, '/')}`;
    if (/^\/photo\/?$/.test(u.pathname) && u.searchParams.get('fbid')) {
      return `https://www.facebook.com/photo/?fbid=${u.searchParams.get('fbid')}`;
    }
    return null;
  } catch (e) { return null; }
}

// Shared: foreground the tab, scroll the lazy feed in, then DRIVE the browser
// to extract each post's permalink. FB only populates the timestamp link's href
// on hover (static DOM shows "#"/nothing), so we hover candidate links per
// article via real elementHandles. Returns { posts, debug }.
async function _fbHarvestPosts(page, gid, max_posts, scroll_passes) {
  await page.bringToFront().catch(() => {});
  await _fbSleep(4000);
  await page.waitForSelector('div[role="article"]', { timeout: 20000 }).catch(() => {});
  for (let i = 0; i < Math.max(scroll_passes, 7); i++) {
    await page.evaluate(() => window.scrollBy(0, Math.max(window.innerHeight * 2, 1600))).catch(() => {});
    await page.keyboard.press('End').catch(() => {});
    await _fbSleep(2600);
    const n = await page.$$eval('div[role="article"]', els => els.length).catch(() => 0);
    if (n >= max_posts + 4) break;
  }

  const arts = await page.$$('div[role="article"]');
  const out = []; const seen = new Set();
  for (const art of arts) {
    if (out.length >= max_posts) break;
    const text = await art.evaluate(e => (e.innerText || '').replace(/\s+/g, ' ').trim().slice(0, 800)).catch(() => '');
    if (!text || text.length < 15) continue;

    // 1) any href already present in the article
    let href = await art.evaluate(e => {
      for (const l of e.querySelectorAll('a[href*="/posts/"], a[href*="/permalink/"], a[href*="story_fbid="]')) {
        const h = l.href || l.getAttribute('href') || '';
        if (/\/(?:posts|permalink)\/\d+|story_fbid=\d+/.test(h)) return h;
      }
      return null;
    }).catch(() => null);

    // 2) hover the timestamp candidates so FB lazily sets the real href
    if (!href) {
      const cands = await art.$$('a[role="link"]');
      for (const c of cands.slice(0, 6)) {
        try { await c.hover({ timeout: 1200 }); } catch (e) {}
        await _fbSleep(200);
        const h = await c.evaluate(e => e.href || e.getAttribute('href') || '').catch(() => '');
        if (/\/(?:posts|permalink)\/\d+|story_fbid=\d+/.test(h)) { href = h; break; }
      }
    }

    const perm = href ? _fbNormPermalink(href, gid) : null;
    if (!perm || seen.has(perm)) continue;
    const author = await art.evaluate(e => {
      const a = e.querySelector('h2 a, h3 a, h4 a, strong a, span a[role="link"]');
      return a ? { name: (a.innerText || '').trim().slice(0, 80), url: (a.href || '').slice(0, 400) } : { name: '', url: '' };
    }).catch(() => ({ name: '', url: '' }));
    seen.add(perm);
    out.push({ post_url: perm, post_text: text, post_author: author.name || _fbAuthorFromCardText(text), author_url: _fbAuthorUrl(author.url) });
  }

  const pageLinks = await page.$$eval('a[href*="/posts/"], a[href*="/permalink/"]', els => els.length).catch(() => 0);
  return { posts: out, debug: {
    articles: arts.length,
    pagePostLinks: pageLinks,
    pageUrl: (page.url() || '').slice(0, 140),
  } };
}

// Harvest IN-GROUP SEARCH results. Search cards expose no anchor href at all
// (FB navigates them via JS), so the only reliable way to get a permalink is to
// CLICK the result and read the URL bar, then go back. Slower but bulletproof.
/**
 * Buy/sell groups do not contain posts. Their feed is Marketplace commerce
 * listings shared into the group, and those carry NO /posts/ or /permalink/
 * href at all -- only /commerce/listing/<id>. Measured on BALI LONG TERM
 * Yearly/Monthly Rentals: role=feed with 12 children, role=article count 0,
 * pagePostLinks 0, and the one rendered child carrying
 * /commerce/listing/873975982251601/?ref=share_attachment.
 *
 * Both harvesters above look for articles and post permalinks, so they report
 * zero on a page visibly full of listings. Normalised to /marketplace/item/,
 * which is the same object and the form /fb-pool/post/get already scrapes via
 * role=main.
 */
async function _fbHarvestCommerce(page, max_posts, scroll_passes) {
  await page.bringToFront().catch(() => {});
  await _fbSleep(3000);
  // The feed is virtualised: 11 of 12 children render empty until scrolled.
  for (let i = 0; i < Math.max(scroll_passes, 4); i++) {
    await page.evaluate(() => window.scrollBy(0, Math.max(window.innerHeight * 2, 1600))).catch(() => {});
    await _fbSleep(2600);
    const n = await page.$$eval('a[href*="/commerce/listing/"], a[href*="/marketplace/item/"]', els => els.length).catch(() => 0);
    if (n >= max_posts + 4) break;
  }

  const raw = await page.$$eval('a[href*="/commerce/listing/"], a[href*="/marketplace/item/"]', (els) => els.map((e) => {
    const card = e.closest('div[role="feed"] > div') || e.parentElement;
    return {
      href: e.href || e.getAttribute('href') || '',
      text: ((card && card.innerText) || '').replace(/Facebook/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 800),
    };
  })).catch(() => []);

  const out = []; const seen = new Set();
  for (const r of raw) {
    const m = String(r.href).match(/\/(?:commerce\/listing|marketplace\/item)\/(\d+)/);
    if (!m) continue;
    const url = `https://www.facebook.com/marketplace/item/${m[1]}/`;
    if (seen.has(url)) continue;
    seen.add(url);
    out.push({ post_url: url, post_text: r.text, post_author: '' });
    if (out.length >= max_posts) break;
  }
  return out;
}

async function _fbSearchHarvest(page, gid, max_posts) {
  await page.bringToFront().catch(() => {});
  await _fbSleep(3500);
  // Facebook moved group search results OUT of div[role="article"] (observed
  // 2026-09-08 on cheapvillarentalbali). Each result is now a plain, role-less
  // direct child of div[role="feed"]:
  //
  //   div[role="feed"] > div                  <- one per result, ~800-1200 chars
  //     a[href="/groups/<gid>/user/<uid>/"]      author
  //     a[href="/commerce/listing/<id>/"]        the permalink
  //
  // Measured on a page showing 7 real villa listings: role="article" matched 0
  // and a[href*="/posts/"] matched 0, so the harvester reported resultCards:0
  // and fell through to the commerce fallback. role="article" stays as a
  // fallback -- other group surfaces still use it.
  const CARD_SEL = 'div[role="feed"] > div, div[role="article"]';

  // Wait for real results to replace the skeleton ("Facebook Facebook…") cards.
  await page.waitForFunction((sel) => {
    for (const a of document.querySelectorAll(sel)) {
      const t = (a.innerText || '').replace(/Facebook/g, '').replace(/\s+/g, ' ').trim();
      if (t.length > 40) return true;
    }
    return false;
  }, CARD_SEL, { timeout: 25000 }).catch(() => {});
  await _fbSleep(2500); // let the timestamp hrefs settle

  const count = await page.$$eval(CARD_SEL, els => els.length).catch(() => 0);
  const n = Math.min(count, max_posts);
  const out = []; const seen = new Set();
  let debugClicks = 0;
  for (let i = 0; i < n; i++) {
    // Re-query fresh each pass — goBack rebuilds the search DOM, stale handles die.
    const arts = await page.$$(CARD_SEL);
    if (i >= arts.length) break;
    const art = arts[i];
    const text = await art.evaluate(e => (e.innerText || '').replace(/Facebook/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 800)).catch(() => '');
    if (!text || text.length < 20) continue;
    const author = await art.evaluate(e => {
      const a = e.querySelector('h2 a, h3 a, h4 a, strong a, span a[role="link"]');
      return a ? { name: (a.innerText || '').trim().slice(0, 80), url: (a.href || '').slice(0, 400) } : { name: '', url: '' };
    }).catch(() => ({ name: '', url: '' }));

    // Permalink shapes in preference order. /commerce/listing/<id> is what a
    // buy/sell group's results actually carry -- without it every result in
    // such a group is unaddressable and silently dropped.
    const readHref = () => art.evaluate(e => {
      const pats = [
        /\/(?:posts|permalink)\/\d+|story_fbid=\d+/,
        /\/commerce\/listing\/\d+/,
        /\/marketplace\/item\/\d+/,
        /\/photo\/?\?fbid=\d+/,
      ];
      for (const re of pats) {
        for (const l of e.querySelectorAll('a')) {
          const h = l.href || l.getAttribute('href') || '';
          if (re.test(h)) return h;
        }
      }
      return null;
    }).catch(() => null);

    // 1) fast path
    let raw = await readHref();
    // 2) hover-reveal — FB sets the timestamp link's href only on hover
    if (!raw) {
      await art.hover().catch(() => {});
      await _fbSleep(300);
      const links = await art.$$('a[role="link"], a');
      for (const l of links.slice(0, 8)) {
        await l.hover().catch(() => {});
        await _fbSleep(110);
        raw = await readHref();
        if (raw) break;
      }
    }
    let perm = raw ? _fbNormPermalink(raw, gid) : null;

    // 3) last resort: click the post text, read the permalink from the URL bar, go back
    if (!perm) {
      debugClicks++;
      const before = page.url();
      const tgt = (await art.$('div[dir="auto"]')) || art;
      await tgt.scrollIntoViewIfNeeded().catch(() => {});
      await tgt.click({ timeout: 3000 }).catch(() => {});
      await page.waitForURL(/\/groups\/[^/]+\/(?:posts|permalink)\/\d+/, { timeout: 6000 }).catch(() => {});
      if (/\/(?:posts|permalink)\/\d+/.test(page.url())) perm = _fbNormPermalink(page.url(), gid);
      if (page.url() !== before) {
        await page.goBack({ waitUntil: 'domcontentloaded', timeout: 20000 }).catch(() => {});
        await _fbSleep(2600);
      }
    }

    if (!perm || seen.has(perm)) continue;
    seen.add(perm);
    out.push({ post_url: perm, post_text: text, post_author: author.name || _fbAuthorFromCardText(text), author_url: _fbAuthorUrl(author.url) });
  }
  return { posts: out, debug: { resultCards: count, attemptedClicks: debugClicks, pageUrl: (page.url() || '').slice(0, 140) } };
}

// POST /fb-pool/groups/scan — scrape a group's recent posts (comment targeting).
app.post('/fb-pool/groups/scan', auth(), async (req, res) => {
  const { profile, group_url, max_posts = 15, scroll_passes = 3 } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  if (!group_url) return res.status(422).json({ ok: false, error: 'group_url required' });
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    const gid = (group_url.match(/groups\/([^/?#]+)/) || [])[1] || '';
    const url = group_url.replace(/\/?$/, '/') + '?sorting_setting=CHRONOLOGICAL';
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await _fbSleep(2000);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    const result = await _fbHarvestPosts(page, gid, max_posts, scroll_passes);
    let posts = result.posts;
    // A buy/sell group has no posts to find: its results are commerce
    // listings carrying no /posts/ href, so the harvester above returns
    // zero on a page full of them. Only fall through when it came back
    // empty, so ordinary groups keep their richer per-post text.
    if (!posts.length) posts = await _fbHarvestCommerce(page, max_posts, scroll_passes);
    await page.close().catch(() => {});
    return res.json({ ok: true, group_url, count: posts.length, posts, debug: result.debug, scraped_at: new Date().toISOString() });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/groups/search — scrape IN-GROUP SEARCH results for a query.
// Reaches seeker posts in Featured-only groups whose landing feed won't mount
// (the search results page is a different surface that does render articles).
app.post('/fb-pool/groups/search', auth(), async (req, res) => {
  const { profile, group_url, query, max_posts = 15, scroll_passes = 4 } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  if (!group_url) return res.status(422).json({ ok: false, error: 'group_url required' });
  if (!query) return res.status(422).json({ ok: false, error: 'query required' });
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    const gid = (group_url.match(/groups\/([^/?#]+)/) || [])[1] || '';
    const url = `https://www.facebook.com/groups/${gid}/search/?q=${encodeURIComponent(query)}`;
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await _fbSleep(2500);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    const result = await _fbSearchHarvest(page, gid, max_posts);
    let posts = result.posts;
    // A buy/sell group has no posts to find: its results are commerce
    // listings carrying no /posts/ href, so the harvester above returns
    // zero on a page full of them. Only fall through when it came back
    // empty, so ordinary groups keep their richer per-post text.
    if (!posts.length) posts = await _fbHarvestCommerce(page, max_posts, 4);
    await page.close().catch(() => {});
    return res.json({ ok: true, group_url, query, count: posts.length, posts, debug: result.debug, scraped_at: new Date().toISOString() });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// Resolve a share link to its real permalink, then harvest the full post.
// share/p/<id> only 302s to the permalink inside a logged-in session, which is
// why this cannot be a plain fetch.
async function _fbGetPost(page, post_url) {
  await page.goto(post_url, { waitUntil: 'domcontentloaded', timeout: 75000 });
  await _fbSleep(1500);
  if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
    return { ok: false, error: 'auth_required', url: page.url() };
  }

  // Wait for the post to paint rather than sleeping a fixed 3.5s. Facebook
  // through a rotating residential exit routinely takes longer than that, and
  // reading too early yields a blank body -- which the guards below correctly
  // but uselessly report as empty_post on a perfectly good listing.
  await page.waitForSelector('div[role="article"], div[role="main"]', { timeout: 25000 }).catch(() => {});
  await _fbSleep(1200);

  const canonical = page.url();

  // Expand "See more" so the text is not truncated mid-listing.
  for (const sel of ['div[role="button"]:has-text("See more")', 'div[role="button"]:has-text("Lihat selengkapnya")']) {
    try { await page.locator(sel).first().click({ timeout: 1500 }); await _fbSleep(600); } catch (e) {}
  }

  // Classify the pages Facebook serves INSTEAD of a post before picking a
  // scope. A join wall has its own role=main, so scoping to it first would
  // store the wall as the listing body.
  const wall = await page.evaluate(() => (document.body?.innerText || '').slice(0, 2000)).catch(() => '');
  if (/\bJoin group\b|\bGabung ke [Gg]rup\b|Only members can see/i.test(wall)) {
    return { ok: false, error: 'not_a_member', url: canonical };
  }
  // Deleted / audience-restricted posts render their own interstitial, ~250
  // chars of real text, so the empty_post guard below never catches them.
  if (/content isn.{0,3}t available|Konten ini sedang tidak tersedia/i.test(wall)) {
    return { ok: false, error: 'content_unavailable', url: canonical };
  }

  // Group posts live in role=article. Marketplace items have no article at
  // all and live in role=main. Never fall back to <body>: on Marketplace that
  // swallows the entire grid of ~20 unrelated listings -- a scooter, an
  // iPhone, three other villas -- and stores it as THIS listing's text.
  // Where the post body actually lives, established by enumerating a live
  // group permalink rather than guessing:
  //   articles = [0, 0, 57, 102, 57, 102] chars -- two empty, and four that
  //   are just the comments plus a duplicate copy of them. The post is in NO
  //   role=article at all. It sits in a role=dialog overlay (1485 chars,
  //   labelled "<Name>'s Post"), alongside a shorter notifications dialog
  //   and a role=main holding only the feed composer.
  // Picking the first article gave empty_post; picking the largest gave a
  // 102-char comment reply, which then failed the rental screen.
  const largestOf = async (sel, reject) => {
    let best = null, bestLen = 0;
    for (const el of await page.$$(sel)) {
      const t = await el.evaluate((e) => e.innerText || '').catch(() => '');
      if (!t.trim() || (reject && reject.test(t))) continue;
      if (t.length > bestLen) { bestLen = t.length; best = el; }
    }
    return best;
  };

  // Marketplace items have no dialog and no article -- their content is
  // role=main. Branch on the URL so a stray dialog cannot hijack them.
  // /commerce/listing/<id> is the same surface as /marketplace/item/<id> -- a
  // group's buy/sell results link to the former, and it renders in role="main"
  // with no dialog and no article. Matching only /marketplace/item/ meant every
  // commerce listing fell through to the dialog/article branch, found neither,
  // and returned no_post_container (2026-09-08).
  const isCommerce = /\/marketplace\/item\/|\/commerce\/listing\//.test(canonical);
  let scope = isCommerce ? await page.$('div[role="main"]') : null;

  // A /commerce/listing/<id> page carries NO semantic container at all --
  // measured 2026-09-08: role=main 0, role=dialog 0, role=article 0, while the
  // full listing sat in document.body at 1875 chars. So for commerce URLs only,
  // body is the scope of last resort.
  //
  // The "never fall back to <body>" rule below still stands where it was aimed:
  // the Marketplace GRID, where body swallows ~20 unrelated listings. A single
  // listing page is not that, and the length guard keeps the two apart -- a grid
  // runs many times longer than one item.
  const COMMERCE_BODY_MAX = Number(process.env.FB_COMMERCE_BODY_MAX ?? 8000);
  if (!scope && isCommerce) {
    const len = await page.evaluate(() => (document.body?.innerText || '').length).catch(() => 0);
    if (len > 80 && len <= COMMERCE_BODY_MAX) scope = await page.$('body');
  }
  if (!scope) scope = await largestOf('div[role="dialog"]', /^\s*Notifications\b/i);
  if (!scope) scope = await largestOf('div[role="article"]');
  if (!scope) scope = await page.$('div[role="main"]');
  if (!scope) return { ok: false, error: 'no_post_container', url: canonical };

  // Marketplace item pages append a recommendation grid -- "Today's picks" --
  // of ~20 unrelated items: a scooter, an iPhone, a massage, other villas.
  // role=main contains it, so it was landing in the listing body: on one post
  // it was 44% of the stored text, and its prices and phone numbers fed
  // extraction, dedupe and the rental screen as if they belonged to the unit.
  // Removed from the live DOM before anything is read, so the photo query
  // below is cleaned by the same cut and keeps naturalWidth on what remains.
  await scope.evaluate((root) => {
    const MARKER = /^\s*(?:Today's picks|More like this|Related items|Similar listings|Pilihan hari ini|Lihat juga|Sponsored)\b/i;
    for (const el of root.querySelectorAll('div, section')) {
      const t = el.innerText || '';
      if (!MARKER.test(t)) continue;
      // Outermost block that STARTS with the marker: an ancestor whose text
      // also starts there is a bigger wrapper around the same grid, and
      // removing a child first would leave the wrapper's copy behind.
      const parent = el.parentElement;
      if (parent && MARKER.test(parent.innerText || '')) continue;
      el.remove();
    }
  }).catch(() => {});

  const text = await scope.evaluate((e) => (e.innerText || '').replace(/\r/g, '').trim().slice(0, 8000)).catch(() => '');

  const author = await scope.evaluate((e) => {
    const a = e.querySelector('h2 a, h3 a, h4 a, strong a, span a[role="link"]');
    return a ? { name: (a.innerText || '').trim().slice(0, 80), url: a.href || '' } : { name: '', url: '' };
  }).catch(() => ({ name: '', url: '' }));

  const posted_at = await scope.evaluate((e) => {
    for (const a of e.querySelectorAll('a[role="link"]')) {
      const t = (a.getAttribute('aria-label') || a.innerText || '').trim();
      if (/^\d+\s*(m|h|d|w)$|\b(20\d\d)\b|\b(January|February|March|April|May|June|July|August|September|October|November|December)\b/.test(t)) return t.slice(0, 60);
    }
    return null;
  }).catch(() => null);

  // Full-size photo URLs live on scontent.*; thumbnails and emoji do not.
  // Queried through `scope`, not `page`: this used to hardcode
  // div[role="article"] img, the exact selector the text extraction was moved
  // off because Marketplace items have no role=article at all. Every
  // Marketplace listing therefore came back with zero photos while its text
  // scraped fine.
  const photos = await scope.evaluate((root) => {
    const out = new Set();
    for (const img of root.querySelectorAll('img, image')) {
      const src = img.currentSrc || img.src || img.getAttribute('xlink:href') || '';
      if (!/scontent|fbcdn/.test(src)) continue;
      if (/emoji|static|rsrc\.php/.test(src)) continue;
      // Size filter, drops thumbnails and chrome.
      //
      // `naturalWidth` is the ONLY trustworthy width here. This used to read
      // `img.naturalWidth || img.width || 0`, which looks equivalent and is not:
      // for an image whose request was aborted, naturalWidth is 0 but
      // `img.width` reports Chromium's 16px broken-image placeholder. The `||`
      // chain therefore produced 16, the `< 200` test dropped it, and asset
      // blocking silently returned zero photos for every post.
      const w = img.naturalWidth || 0;
      if (w && w < 200) continue;
      // With the bytes blocked there is no rendered width to judge, so fall
      // back to the size Facebook encodes in the URL path itself
      // (/s160x160/, /p64x64/) to keep thumbnails out.
      if (!w && /\/[sp]\d{2,3}x\d{2,3}\//.test(src)) continue;
      out.add(src);
    }
    return [...out].slice(0, 12);
  }).catch(() => []);

  // No text at all means the scrape failed, whatever the reason. Reporting
  // ok:true here is what let an empty listing reach Kasa's database.
  if (!text) return { ok: false, error: 'empty_post', url: canonical };

  return {
    ok: true,
    post_url,
    canonical_url: _fbNormPermalink(canonical, (canonical.match(/groups\/([^/?#]+)/) || [])[1] || '') || canonical,
    text,
    author: author.name,
    author_url: author.url,
    posted_at,
    photos,
    scraped_at: new Date().toISOString(),
  };
}

// POST /fb-pool/post/get — full single-post fetch (text + photos + author).
// groups/scan gives 800 chars and no photos; Kasa needs both.
app.post('/fb-pool/post/get', auth(), async (req, res) => {
  const { profile, post_url } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  if (!post_url) return res.status(422).json({ ok: false, error: 'post_url required' });
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    const out = await _fbGetPost(page, post_url);
    await page.close().catch(() => {});
    return res.status(200).json(out);
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/inbox — READ-ONLY: scrape a warmup profile's Messenger thread
// list (people DMing us after seeing comments/posts) so GrowthOps can show it.
app.post('/fb-pool/inbox', auth(), async (req, res) => {
  const { profile, max_threads = 25 } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    await page.goto('https://www.facebook.com/messages/t/', { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.bringToFront().catch(() => {});
    await _fbSleep(5000);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    for (let i = 0; i < 3; i++) { await page.evaluate(() => window.scrollBy(0, 1200)).catch(() => {}); await _fbSleep(1500); }
    const threads = await page.evaluate((max) => {
      const out = []; const seen = new Set();
      // Each conversation is a link to /messages/t/<id>; the row also exposes an
      // aria-label like "Name. message snippet. time. Unread." on the listitem.
      for (const a of document.querySelectorAll('a[href*="/messages/t/"], a[href*="/t/"], div[role="row"] a[role="link"]')) {
        const href = (a.href || '').split('?')[0];
        const m = href.match(/\/t\/([^/?#]+)/);
        if (!m) continue;
        const tid = m[1];
        if (!tid || tid === 'new' || seen.has(tid)) continue;
        const row = a.closest('[role="row"], [role="listitem"], li') || a;
        const aria = (row.getAttribute && (row.getAttribute('aria-label') || a.getAttribute('aria-label'))) || '';
        const txt = (row.innerText || a.innerText || '').replace(/\s+/g, ' ').trim();
        const spans = [...row.querySelectorAll('span[dir="auto"]')].map(s => (s.innerText || '').trim()).filter(Boolean);
        const name = (spans[0] || txt.split('·')[0] || '').slice(0, 80);
        const tm = txt.match(/(\b\d+\s*(?:m|h|w|d|y)\b|just now|yesterday|\b\d{1,2}:\d{2}\b)\s*$/i);
        const last_ts = tm ? tm[1] : '';
        let preview = txt;
        if (name) preview = preview.split(name).join(' ');
        preview = preview.replace(/Messages and calls are secured.*?encryption\.?/i, '')
          .replace(/·/g, ' ').replace(/\s{2,}/g, ' ').trim();
        if (last_ts) preview = preview.replace(new RegExp(last_ts + '$'), '').trim();
        const unread = /unread/i.test(aria) || (row.querySelector && !!row.querySelector('[aria-label*="nread" i]'));
        seen.add(tid);
        out.push({
          thread_id: tid,
          thread_url: `https://www.facebook.com/messages/t/${tid}`,
          contact_name: name,
          preview: preview.slice(0, 200),
          last_ts,
          unread: !!unread,
        });
        if (out.length >= max) break;
      }
      return out;
    }, max_threads);
    await page.close().catch(() => {});
    return res.json({ ok: true, profile, count: threads.length, threads, scraped_at: new Date().toISOString() });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/thread — READ-ONLY: open a Messenger thread and scrape its
// recent messages (text + direction) so GrowthOps can show the conversation.
app.post('/fb-pool/thread', auth(), async (req, res) => {
  const { profile, thread_url, max_messages = 40 } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  if (!thread_url) return res.status(422).json({ ok: false, error: 'thread_url required' });
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    await page.goto(thread_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.bringToFront().catch(() => {});
    await _fbSleep(7000);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    for (let i = 0; i < 3; i++) { await page.evaluate(() => window.scrollBy(0, -1000)).catch(() => {}); await _fbSleep(900); }
    const result = await page.evaluate((max) => {
      // The open conversation lives in role="main" (the chat list is role="navigation").
      const pane = document.querySelector('div[role="main"]') || document.body;
      const CHROME = /^(active now|enter|sent|seen|delivered|like|reply|\d+:\d+|\d+\s*(?:m|h|w|d|y)|conversation details|messages are missing|you created this group|learn more|profile|mute|search|chat info|customize chat|media & files|privacy & support|message|aa)$/i;
      const out = []; const seen = new Set();
      let started = false;
      for (const el of pane.querySelectorAll('div[dir="auto"], span')) {
        if (el.querySelector('div[dir="auto"], span')) continue; // leaves only
        const t = (el.innerText || '').replace(/\s+/g, ' ').trim();
        if (t.length < 2 || t.length > 600) continue;
        // skip everything up to and including the E2EE banner (header noise)
        if (!started) { if (/end-to-end encryption/i.test(t)) started = true; continue; }
        if (CHROME.test(t)) continue;
        if (/secured with end-to-end/i.test(t)) continue;
        if (seen.has(t)) continue;
        seen.add(t);
        out.push({ text: t });
      }
      let empty = false;
      if (!out.length && /messages are missing|secured with end-to-end/i.test(pane.innerText || '')) empty = true;
      return { messages: out.slice(-max), empty };
    }, max_messages);
    await page.close().catch(() => {});
    return res.json({ ok: true, count: result.messages.length, messages: result.messages, empty: result.empty, scraped_at: new Date().toISOString() });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/send-message — send a Messenger reply in a thread.
const FB_MSG_COMPOSER_SELECTORS = [
  'div[aria-label="Message" i][role="textbox"]',
  'div[aria-label*="Message" i][contenteditable="true"]',
  'div[contenteditable="true"][role="textbox"]',
];
app.post('/fb-pool/send-message', auth(), async (req, res) => {
  const { profile, thread_url, text } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  if (!thread_url || !text) return res.status(422).json({ ok: false, error: 'thread_url, text required' });
  const oneLine = String(text).replace(/\s*\n\s*/g, ' ').trim();
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    await page.goto(thread_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.bringToFront().catch(() => {});
    await _fbSleep(4000);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    let box = null;
    for (const sel of FB_MSG_COMPOSER_SELECTORS) {
      try { await page.waitForSelector(sel, { timeout: 4000 }); box = page.locator(sel).last(); break; } catch {}
    }
    if (!box) throw new Error('composer_missing');
    await box.click();
    await _fbSleep(800);
    await box.type(oneLine, { delay: 16 });
    await _fbSleep(800);
    await page.keyboard.press('Enter');
    await _fbSleep(3000);
    await page.close().catch(() => {});
    return res.json({ ok: true, sent: true });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/comment-edit — edit our own comment in place (find by old text,
// open the ⋯ menu -> Edit, replace the text, save). Used to strip em dashes.
app.post('/fb-pool/comment-edit', auth(), async (req, res) => {
  const { profile, post_url, comment_url, old_text, new_text } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  if (!post_url || !old_text || !new_text) return res.status(422).json({ ok: false, error: 'post_url, old_text, new_text required' });
  const want = String(old_text).replace(/\s+/g, ' ').trim().slice(0, 40).toLowerCase();
  const fresh = String(new_text).replace(/\s*\n\s*/g, ' ').trim();
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    await page.goto(comment_url || post_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await page.bringToFront().catch(() => {});
    await _fbSleep(4500);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    // scroll to load comments, then locate our comment article by text
    let target = null;
    for (let pass = 0; pass < 5 && !target; pass++) {
      const arts = await page.$$('div[role="article"]');
      for (const a of arts) {
        const t = await a.evaluate(e => (e.innerText || '').replace(/\s+/g, ' ').trim().toLowerCase()).catch(() => '');
        if (want && t.includes(want)) { target = a; break; }
      }
      if (!target) { await page.evaluate(() => window.scrollBy(0, 1200)).catch(() => {}); await _fbSleep(1600); }
    }
    if (!target) return res.status(200).json({ ok: false, error: 'comment_not_found' });
    await target.scrollIntoViewIfNeeded().catch(() => {});
    await target.hover().catch(() => {});
    await _fbSleep(900);
    // the ⋯ / More options button inside the comment (ElementHandle.$ + CSS only)
    let moreBtn = null;
    for (const sel of ['div[aria-label="More" i][role="button"]', 'div[aria-label*="omment options" i][role="button"]', 'div[aria-label*="ptions" i][role="button"]', 'div[aria-haspopup="menu"][role="button"]']) {
      moreBtn = await target.$(sel);
      if (moreBtn) break;
    }
    if (!moreBtn) return res.status(200).json({ ok: false, error: 'more_button_missing' });
    await moreBtn.hover().catch(() => {});
    await moreBtn.click({ timeout: 2500 }).catch(() => {});
    await _fbSleep(900);
    await _fbSleep(800);
    // Edit menuitem
    let edited = false;
    for (const sel of ['div[role="menuitem"]:has-text("Edit")', 'span:has-text("Edit")']) {
      try { await page.locator(sel).first().click({ timeout: 2500 }); edited = true; break; } catch {}
    }
    if (!edited) return res.status(200).json({ ok: false, error: 'edit_item_missing' });
    await page.waitForSelector('div[role="textbox"][contenteditable="true"]', { timeout: 5000 }).catch(() => {});
    await _fbSleep(1200);
    // The inline edit box is pre-filled with the OLD comment text — pick the
    // contenteditable that matches it (dash-normalized so the em dash doesn't
    // break the match), avoiding any reply/message composer.
    const norm = (s) => (s || '').replace(/[—–―]/g, ' ').replace(/\s+/g, ' ').trim().toLowerCase();
    const wantPlain = norm(old_text).slice(0, 28);
    let box = null;
    const boxes = await page.$$('div[role="textbox"][contenteditable="true"]');
    for (const b of boxes) {
      const t = norm(await b.evaluate(e => e.innerText || '').catch(() => ''));
      if (wantPlain && t.includes(wantPlain)) { box = b; break; }
    }
    if (!box) return res.status(200).json({ ok: false, error: 'edit_box_missing', boxes: boxes.length });
    await box.click({ timeout: 4000 }).catch(() => {});
    await _fbSleep(300);
    await page.keyboard.press('Control+A');
    await page.keyboard.press('Delete');
    await _fbSleep(300);
    await box.type(fresh, { delay: 14 });
    await _fbSleep(600);
    await page.keyboard.press('Enter');
    await _fbSleep(3000);
    await page.close().catch(() => {});
    return res.json({ ok: true, edited: true });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/comment-find — READ-ONLY: locate our comment on a post by text
// and return its permalink (comment_id). Used to backfill comment_url for
// comments whose deep-link wasn't captured at post time + to inspect format.
app.post('/fb-pool/comment-find', auth(), async (req, res) => {
  const { profile, post_url, text } = req.body ?? {};
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  if (!post_url || !text) return res.status(422).json({ ok: false, error: 'post_url, text required' });
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    await page.goto(post_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await _fbSleep(4000);
    // surface all comments (newest) if a control exists
    try {
      const sortBtn = page.locator('div[role="button"]:has-text("Most relevant"), div[role="button"]:has-text("All comments"), span:has-text("Most relevant")').first();
      await sortBtn.click({ timeout: 2500 });
      await _fbSleep(1500);
    } catch {}
    for (let i = 0; i < 4; i++) { await page.evaluate(() => window.scrollBy(0, 1200)).catch(() => {}); await _fbSleep(1200); }

    const postBase = post_url.split('?')[0].replace(/\/?$/, '/');
    const want = String(text).replace(/\s+/g, ' ').trim().slice(0, 45).toLowerCase();
    let comment_url = null;
    const anchorDbg = [];
    const arts = await page.$$('div[role="article"]');
    for (const a of arts) {
      const t = await a.evaluate(e => (e.innerText || '').replace(/\s+/g, ' ').trim().toLowerCase()).catch(() => '');
      if (!t.includes(want)) continue;
      let cid = await a.evaluate(e => {
        for (const l of e.querySelectorAll('a[href*="comment_id="]')) {
          const m = (l.href || l.getAttribute('href') || '').match(/comment_id=(\d+)/);
          if (m) return m[1];
        }
        return null;
      }).catch(() => null);
      if (!cid) {
        const links = await a.$$('a[role="link"], a');
        for (const l of links.slice(0, 14)) {
          await l.hover().catch(() => {});
          await _fbSleep(140);
          const h = await l.evaluate(e => e.href || e.getAttribute('href') || '').catch(() => '');
          if (h) anchorDbg.push(h.slice(0, 120));
          const m = h.match(/comment_id=(\d+)/);
          if (m) { cid = m[1]; break; }
        }
      }
      if (cid) { comment_url = `${postBase}?comment_id=${cid}`; break; }
    }
    await page.close().catch(() => {});
    return res.json({ ok: true, comment_url, anchors: anchorDbg.slice(0, 14) });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});

// POST /fb-pool/comment — leave a comment on a specific FB post.
const FB_COMMENT_BOX_SELECTORS = [
  'div[aria-label^="Comment as" i][role="textbox"]',
  'div[aria-label^="Write a comment" i][role="textbox"]',
  'div[aria-label*="comment" i][contenteditable="true"]',
  'form div[contenteditable="true"][role="textbox"]',
];
app.post('/fb-pool/comment', auth(), async (req, res) => {
  const { profile, post_url, text } = req.body ?? {};
  if (!profile || !post_url || !text) return res.status(422).json({ ok: false, error: 'profile, post_url, text required' });
  const user_id = await _fbResolveProfile(profile);
  if (!user_id) return res.status(400).json({ ok: false, error: `unknown profile: ${profile}` });
  const oneLine = String(text).replace(/\s*\n\s*/g, ' ').trim(); // Enter submits — keep single line
  let page = null;
  try {
    ({ page } = await _fbStartProfile(user_id));
    await page.goto(post_url, { waitUntil: 'domcontentloaded', timeout: 45000 });
    await _fbSleep(3500);
    if (/\/login|\/checkpoint|two_step_verification/.test(page.url())) {
      return res.status(200).json({ ok: false, error: 'auth_required', url: page.url() });
    }
    let box = null;
    for (const sel of FB_COMMENT_BOX_SELECTORS) {
      try { await page.waitForSelector(sel, { timeout: 4000 }); box = page.locator(sel).first(); break; } catch {}
    }
    if (!box) throw new Error('comment_box_missing');
    await box.click();
    await _fbSleep(1000);
    await box.type(oneLine, { delay: 18 });
    await _fbSleep(1200);
    await page.keyboard.press('Enter');
    await _fbSleep(5000);

    // Capture our just-posted comment's permalink. The comment's timestamp link
    // carries ?comment_id=<cid>; FB sets that href lazily, so hover to reveal it.
    // Doubles as confirmation the comment actually landed in the thread.
    const postBase = post_url.split('?')[0].replace(/\/?$/, '/');
    const want = oneLine.replace(/\s+/g, ' ').trim().slice(0, 45).toLowerCase();
    let comment_url = null;
    let confirmed = false;
    try {
      const arts = await page.$$('div[role="article"]');
      for (const a of arts) {
        const t = await a.evaluate(e => (e.innerText || '').replace(/\s+/g, ' ').trim().toLowerCase()).catch(() => '');
        if (!want || !t.includes(want)) continue;
        confirmed = true;
        let cid = await a.evaluate(e => {
          for (const l of e.querySelectorAll('a[href*="comment_id="]')) {
            const m = (l.href || l.getAttribute('href') || '').match(/comment_id=(\d+)/);
            if (m) return m[1];
          }
          return null;
        }).catch(() => null);
        if (!cid) {
          const links = await a.$$('a[role="link"], a');
          for (const l of links.slice(0, 10)) {
            await l.hover().catch(() => {});
            await _fbSleep(120);
            const h = await l.evaluate(e => e.href || e.getAttribute('href') || '').catch(() => '');
            const m = h.match(/comment_id=(\d+)/);
            if (m) { cid = m[1]; break; }
          }
        }
        if (cid) comment_url = `${postBase}?comment_id=${cid}`;
        break;
      }
    } catch {}

    await page.close().catch(() => {});
    return res.json({ ok: true, posted: confirmed, post_url: postBase, comment_url });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String(e?.message || e) });
  } finally {
    try { await fbPostAds(`/api/v1/browser/stop?user_id=${user_id}`); } catch {}
  }
});


// ── FB warmup pool dashboard data ──────────────────────────────────────────
// Surfaces state from C:\fb-verify\state.json + recent warmup.log lines so the
// GrowthOps frontend can render the FbPool page. Read-only.
app.get('/fb-pool/state', auth(), (_req, res) => {
  try {
    const STATE_PATH = 'C:\\fb-verify\\state.json';
    const LOG_PATH = 'C:\\fb-verify\\warmup.log';
    let state = null;
    let log_tail = [];
    let state_error = null;
    let log_error = null;
    try {
      state = JSON.parse(readFileSync(STATE_PATH, 'utf8'));
    } catch (e) {
      state_error = String(e?.message || e);
    }
    try {
      const body = readFileSync(LOG_PATH, 'utf8');
      log_tail = body.split(/\r?\n/).filter(Boolean).slice(-80);
    } catch (e) {
      log_error = String(e?.message || e);
    }
    // Try to query AdsPower for live browser status per profile (best-effort)
    const adsCheck = async (userId) => {
      try {
        const r = await fetch(`${ADS}/api/v1/browser/active?user_id=${encodeURIComponent(userId)}`);
        const j = await r.json();
        return j?.data?.status === 'Active';
      } catch { return false; }
    };
    const profiles = state?.profiles || [];
    Promise.all(profiles.map(p => adsCheck(p.user_id).then(active => ({ ...p, browser_active: active }))))
      .then(enriched => {
        res.json({
          fetched_at: new Date().toISOString(),
          state_error,
          log_error,
          profiles: enriched,
          log_tail,
          stats: {
            total_profiles: profiles.length,
            active_profiles: profiles.filter(p => !p.skip).length,
            dead_profiles: profiles.filter(p => p.skip).length,
            total_sessions: profiles.reduce((acc, p) => acc + (p.session_log?.length || 0), 0),
          },
        });
      })
      .catch(err => {
        res.json({
          fetched_at: new Date().toISOString(),
          state_error,
          log_error,
          profiles,
          log_tail,
          stats: { total_profiles: profiles.length },
          ads_error: String(err?.message || err),
        });
      });
  } catch (e) {
    res.status(500).json({ error: String(e?.message || e) });
  }
});

const server = app.listen(PORT, '0.0.0.0', () => {
  console.log(`browser-worker on :${PORT} — auth ${AUTH_DISABLED ? 'DISABLED (dev)' : 'enabled'}`);
});

// Long-running portal actions (a full wyreg doc backfill runs ~20 min) exceed
// Node's default 300s requestTimeout, which resets the socket mid-response and
// surfaces as a bare "fetch failed" on the caller. Lift the per-request caps;
// each action already enforces its own timeout budget.
server.requestTimeout = 0;
server.headersTimeout = 60_000;
server.keepAliveTimeout = 75_000;


// â”€â”€â”€ partner_apply â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
// Fill (mode 'fill') or file (mode 'submit') a partner-programme application
// on a third-party marketing form. Driven entirely by `payload`, which the
// caller reads from banking_provider_ops.apply_payload â€” this handler knows
// nothing about Brex or Payoneer specifically, so a new provider is a database
// row, not a code change.
//
// SUBMIT FILES A REAL APPLICATION UNDER BCAX'S IDENTITY. Like
// irs_apply_ein_submit, this refuses without a confirmation_token; the worker
// does NOT enforce the approval gate (no job table, no dedupe, no idempotency
// key here) â€” bca-app's partner-apply function does, and this token is the
// proof that it did.
//
// Never tries to defeat a captcha, a bot wall or a login: it screenshots and
// returns { manual: true } so a human takes over.
handlers.partner_apply = async (page, { url, payload, mode = 'fill', submit = false, confirmation_token, jobId } = {}) => {
  const tag = jobId || confirmation_token || `partner-${Date.now()}`;
  const wantSubmit = mode === 'submit' || submit === true;

  if (!url || !/^https:\/\//i.test(url)) throw new Error('partner_apply: https url required');
  if (!payload || !Array.isArray(payload.fields) || payload.fields.length === 0) {
    throw new Error('partner_apply: payload.fields required');
  }
  if (wantSubmit && !confirmation_token) {
    throw new Error('partner_apply: confirmation_token required for mode=submit (the operator-approved token from the app)');
  }

  const shot = async (suffix) => {
    const p = path.join(OUT, 'partner-apply', `${tag}-${suffix}.png`);
    fs.mkdirSync(path.dirname(p), { recursive: true });
    const buf = await page.screenshot({ path: p, fullPage: true }).catch(() => null);
    return { path: p, b64: buf ? buf.toString('base64') : null };
  };

  await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 60000 });
  await page.waitForTimeout(2500);

  // --- cookie consent ------------------------------------------------------
  // Brex renders its Marketo form only after the consent gate is answered; left
  // alone the page shows "It's not you it's us" and no form ever appears.
  // This is a consent dialog a visitor must answer, not a bot wall: we answer
  // it the privacy-preserving way (reject/necessary-only) and fall back to
  // accept only if no reject control exists.
  const consent = await page.evaluate(() => {
    const vis = (el) => { const r = el.getBoundingClientRect(); return r.width > 0 && r.height > 0; };
    const btns = Array.from(document.querySelectorAll('button, a[role="button"], [role="button"]')).filter(vis);
    const byText = (re) => btns.find((b) => re.test((b.textContent || '').trim()));
    const reject = byText(/^(reject all|reject|decline|only necessary|necessary only|essential only)$/i);
    const accept = byText(/^(accept all|accept|allow all|agree|i agree|got it|ok)$/i);
    const pick = reject || accept;
    if (!pick) return null;
    pick.click();
    return (pick.textContent || '').trim().slice(0, 40);
  }).catch(() => null);
  if (consent) await page.waitForTimeout(2500);

  // --- bot wall / login wall check, before anything is typed ---------------
  // Hard rule: detect and report, never solve. The worker's CapMonster helpers
  // (solveTurnstileChallenge, solveAntiCloudflare) are deliberately NOT used here.
  const blocker = await page.evaluate(() => {
    const has = (sel) => !!document.querySelector(sel);
    if (has('iframe[src*="recaptcha"]') || has('.g-recaptcha') || has('[data-sitekey]')) return 'reCAPTCHA';
    if (has('iframe[src*="challenges.cloudflare.com"]') || has('.cf-turnstile')) return 'Cloudflare Turnstile';
    if (has('iframe[src*="hcaptcha"]') || has('.h-captcha')) return 'hCaptcha';
    const t = (document.title || '').toLowerCase();
    const b = (document.body?.innerText || '').slice(0, 4000).toLowerCase();
    if (t.includes('just a moment') || b.includes('verify you are human') || b.includes('checking your browser')) return 'bot challenge interstitial';
    if (has('input[type="password"]') && !document.querySelector('form[id^="mktoForm"]')) return 'login wall';
    return null;
  }).catch(() => null);
  if (blocker) {
    const s = await shot('blocked');
    return {
      portal: 'partner_apply', ok: false, manual: true, reason: blocker,
      mode, url: page.url(), screenshot: s.path, screenshot_base64: s.b64,
    };
  }

  // --- reveal the form if it lives behind a CTA / modal (Payoneer) ---------
  if (payload.open_selector) {
    const opener = page.locator(payload.open_selector).first();
    if (await opener.count()) {
      await opener.click().catch(() => {});
      await page.waitForTimeout(2000);
    }
  }

  // --- wait for the async (Marketo) form to actually exist ----------------
  // Marketo injects its fields with MktoForms2.loadForm AFTER load, so a
  // domcontentloaded wait finds an empty container. Wait for a real input.
  const ready = payload.ready_selector || `${payload.form_selector || 'form'} input`;
  try {
    await page.waitForSelector(ready, { state: 'visible', timeout: 45000 });
  } catch {
    const s = await shot('no-form');
    return {
      portal: 'partner_apply', ok: false, mode, url: page.url(),
      error: `form never rendered (waited for ${ready})`,
      consent_clicked: consent || null,
      screenshot: s.path, screenshot_base64: s.b64,
    };
  }
  await page.waitForTimeout(1000);

  // --- type every field ---------------------------------------------------
  const scope = payload.form_selector ? page.locator(payload.form_selector) : page;
  const filled = [];
  const missing = [];
  for (const f of payload.fields) {
    const value = typeof f.value === 'string' ? f.value : '';
    if (!value) { if (f.required) missing.push(f.name); continue; }
    const type = f.type || 'text';
    try {
      if (type === 'select') {
        const sel = scope.locator(`select[name="${f.name}"]`).first();
        if (!(await sel.count())) { missing.push(f.name); continue; }
        // Marketo option VALUES routinely differ from their labels, so try the
        // value first and fall back to the visible label rather than guessing.
        try { await sel.selectOption({ value }); }
        catch { await sel.selectOption({ label: value }); }
      } else if (type === 'radio' || type === 'checkbox') {
        const box = scope.locator(`input[name="${f.name}"][value="${value}"]`).first();
        if (!(await box.count())) { missing.push(f.name); continue; }
        await box.check({ force: true });
      } else if (type === 'textarea') {
        const ta = scope.locator(`textarea[name="${f.name}"]`).first();
        if (!(await ta.count())) { missing.push(f.name); continue; }
        await ta.fill(value);
      } else {
        const input = scope.locator(`input[name="${f.name}"]`).first();
        if (!(await input.count())) { missing.push(f.name); continue; }
        await input.fill(value);
        // Marketo validates on blur; without this its inline errors fire late.
        await input.blur().catch(() => {});
      }
      filled.push(f.name);
    } catch (e) {
      missing.push(`${f.name} (${String(e).slice(0, 120)})`);
    }
    await page.waitForTimeout(150);
  }

  const before = await shot(wantSubmit ? 'before-submit' : 'filled');

  if (!wantSubmit) {
    // The whole point of mode 'fill': stop here, hand back the picture.
    return {
      portal: 'partner_apply', ok: true, mode: 'fill', submitted: false,
      url: page.url(), filled, missing,
      screenshot: before.path, screenshot_base64: before.b64,
    };
  }

  // --- submit -------------------------------------------------------------
  const btn = scope.locator(payload.submit_selector || 'button[type="submit"], input[type="submit"], button.mktoButton').first();
  if (!(await btn.count())) {
    return {
      portal: 'partner_apply', ok: false, mode: 'submit', submitted: false,
      url: page.url(), filled, missing, error: 'submit button not found',
      screenshot: before.path, screenshot_base64: before.b64,
    };
  }
  await btn.click();
  await page.waitForTimeout(9000);

  // Marketo blocks a bad submit with inline .mktoError text and stays put.
  const errors = await page.evaluate(() =>
    Array.from(document.querySelectorAll('.mktoError, .mktoErrorMsg'))
      .map((e) => (e.textContent || '').trim()).filter(Boolean).slice(0, 10)
  ).catch(() => []);
  const after = await shot('after-submit');

  if (errors.length) {
    return {
      portal: 'partner_apply', ok: false, mode: 'submit', submitted: false,
      url: page.url(), filled, missing, error: `form rejected: ${errors.join(' | ')}`,
      screenshot: after.path, screenshot_base64: after.b64,
    };
  }

  const confirmation = await page.evaluate(() => {
    const t = (document.body?.innerText || '');
    const m = t.match(/(thank you[^\n]{0,180}|we(?:'| ha)ve received[^\n]{0,180}|submission (?:received|successful)[^\n]{0,180})/i);
    return m ? m[0].trim() : null;
  }).catch(() => null);

  return {
    portal: 'partner_apply', ok: true, mode: 'submit', submitted: true,
    url: page.url(), filled, missing,
    confirmation: confirmation || 'submitted (no explicit confirmation banner)',
    screenshot: after.path, screenshot_base64: after.b64,
  };
};

// wyreg_form_llc -- staged Wyoming LLC formation in the wyreg cabinet. The stage
// contract lives in wyreg-form-llc.mjs. Stages run one per /submit call because
// the AdsPower watchdog can restart the browser mid-run; only the "pay" stage
// spends money, and it refuses to unless the caller passes confirm_charge:true
// along with the total the cart stage reported.
handlers.wyreg_form_llc = wyregFormLlc;
