// Kakao / Google / Apple login. Keys live only in the Worker's secrets:
//   KAKAO_REST_KEY KAKAO_SECRET KAKAO_ADMIN_KEY  GOOGLE_ID GOOGLE_SECRET  APPLE_KEY_ID APPLE_P8
//
// web + app browser:  POST /api/login/begin {g,p,app} -> {url,sec};  provider -> /auth/cb/<p> -> game#login=<code> (or snowrace://login?c=<code>)
//                     POST /api/login/finish {code,sec}   the one-time code only works together with the secret kept by the phone that started
// iOS Apple sheet:    POST /api/login/apple {g,ac,n}
// All id tokens come straight from the provider's token endpoint over TLS, so their signature needs no extra check.
const HOST = "https://snow-race.isaachgray.workers.dev", WEB = "https://isaac1029-cpu.github.io/snow-race/";
const TEAM = "Q3ZCDN5J8S", APP_ID = "io.github.isaac1029.snowrace", WEB_ID = APP_ID + ".web";
const STATE_MS = 10 * 60000;

export const LOGIN_TABLES = [
  "CREATE TABLE IF NOT EXISTS accounts(p TEXT, sub TEXT, g TEXT, rt TEXT, cid TEXT, pic TEXT, at INTEGER, PRIMARY KEY(p, sub))",
  "CREATE UNIQUE INDEX IF NOT EXISTS accounts_g ON accounts(g)",
  "CREATE TABLE IF NOT EXISTS auth(st TEXT PRIMARY KEY, g TEXT, p TEXT, app INTEGER, sec TEXT, code TEXT, res TEXT, at INTEGER)",
];

const rand = () => [...crypto.getRandomValues(new Uint8Array(24))].map(x => x.toString(16).padStart(2, "0")).join("");
const b64u = b => btoa(typeof b === "string" ? b : String.fromCharCode(...new Uint8Array(b))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const claims = t => JSON.parse(new TextDecoder().decode(Uint8Array.from(atob(String(t).split(".")[1].replace(/-/g, "+").replace(/_/g, "/")), c => c.charCodeAt(0))));
const cb = p => HOST + "/auth/cb/" + p;
export const configured = env => [env.KAKAO_REST_KEY && "kakao", env.GOOGLE_ID && env.GOOGLE_SECRET && "google", env.APPLE_KEY_ID && env.APPLE_P8 && "apple"].filter(Boolean);

async function form(url, o, headers) {
  const r = await fetch(url, { method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", ...headers }, body: new URLSearchParams(o) });
  const t = await r.text(); if (!r.ok) throw new Error(new URL(url).host + " " + r.status + " " + t.slice(0, 200));
  return t ? JSON.parse(t) : {};
}
async function appleSecret(env, cid) {
  const pem = env.APPLE_P8.replace(/-----[^-]+-----|\\n|\s/g, ""), now = Math.floor(Date.now() / 1000);
  const key = await crypto.subtle.importKey("pkcs8", Uint8Array.from(atob(pem), c => c.charCodeAt(0)), { name: "ECDSA", namedCurve: "P-256" }, false, ["sign"]);
  const body = b64u(JSON.stringify({ alg: "ES256", kid: env.APPLE_KEY_ID })) + "." + b64u(JSON.stringify({ iss: TEAM, iat: now, exp: now + 600, aud: "https://appleid.apple.com", sub: cid }));
  return body + "." + b64u(await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, key, new TextEncoder().encode(body)));
}
async function appleUser(env, code, cid, name) {
  const o = { client_id: cid, client_secret: await appleSecret(env, cid), code, grant_type: "authorization_code" };
  if (cid === WEB_ID) o.redirect_uri = cb("apple");
  const t = await form("https://appleid.apple.com/auth/token", o);
  return { p: "apple", sub: claims(t.id_token).sub, name: name || "", pic: "", rt: t.refresh_token || "", cid };
}
async function kakaoUser(env, code) {
  const o = { grant_type: "authorization_code", client_id: env.KAKAO_REST_KEY, redirect_uri: cb("kakao"), code };
  if (env.KAKAO_SECRET) o.client_secret = env.KAKAO_SECRET;
  const t = await form("https://kauth.kakao.com/oauth/token", o);
  const r = await fetch("https://kapi.kakao.com/v2/user/me", { headers: { authorization: "Bearer " + t.access_token } });
  if (!r.ok) throw new Error("kakao me " + r.status);
  const u = await r.json(), f = (u.kakao_account && u.kakao_account.profile) || {};
  // only the address of the picture is kept, and only from Kakao's own picture server
  const m = !f.is_default_image && /^https?:\/\/k\.kakaocdn\.net\/([\w\/.\-]{4,180})$/.exec(f.thumbnail_image_url || f.profile_image_url || "");
  return { p: "kakao", sub: String(u.id), name: f.nickname || "", pic: m ? m[1] : "", rt: "", cid: "" };
}
async function googleUser(env, code) {
  const t = await form("https://oauth2.googleapis.com/token", { grant_type: "authorization_code", client_id: env.GOOGLE_ID, client_secret: env.GOOGLE_SECRET, redirect_uri: cb("google"), code });
  const c = claims(t.id_token); return { p: "google", sub: String(c.sub), name: c.given_name || c.name || "", pic: "", rt: "", cid: "" };
}

// attach this login to the phone's record, or move the phone's guest record into the account that already exists
async function link(db, g, u, now) {
  const acc = await db.prepare("SELECT * FROM accounts WHERE p=? AND sub=?").bind(u.p, u.sub).first();
  if (!acc) {
    if (await db.prepare("SELECT 1 FROM accounts WHERE g=?").bind(g).first()) g = crypto.randomUUID();
    await db.batch([
      db.prepare("INSERT OR IGNORE INTO players(g,n,ch,fc,created,seen) VALUES(?,'',0,'L',?,?)").bind(g, now, now),
      db.prepare("INSERT INTO accounts(p,sub,g,rt,cid,pic,at) VALUES(?,?,?,?,?,?,?)").bind(u.p, u.sub, g, u.rt, u.cid, u.pic, now),
    ]);
    return { g, fresh: 1 };
  }
  const S = [db.prepare("UPDATE accounts SET pic=?, rt=CASE WHEN ?='' THEN rt ELSE ? END, cid=CASE WHEN ?='' THEN cid ELSE ? END WHERE p=? AND sub=?").bind(u.pic, u.rt, u.rt, u.rt, u.cid, u.p, u.sub)];
  const old = g !== acc.g && !(await db.prepare("SELECT 1 FROM accounts WHERE g=?").bind(g).first()) && await db.prepare("SELECT * FROM players WHERE g=?").bind(g).first();
  const p = await db.prepare("SELECT * FROM players WHERE g=?").bind(acc.g).first();
  if (old && p) {
    const best = JSON.parse(p.best), chars = JSON.parse(p.chars);
    for (const [m, t] of Object.entries(JSON.parse(old.best))) if (!best[m] || t[0] < best[m][0]) best[m] = t;
    for (const [c, n] of Object.entries(JSON.parse(old.chars))) chars[c] = (chars[c] || 0) + n;
    S.push(db.prepare("UPDATE players SET plays=plays+?, wins=wins+?, top3=top3+?, best=?, chars=?, seen=? WHERE g=?").bind(old.plays, old.wins, old.top3, JSON.stringify(best), JSON.stringify(chars), now, acc.g),
      db.prepare("UPDATE OR IGNORE races SET g=? WHERE g=?").bind(acc.g, g), db.prepare("DELETE FROM races WHERE g=?").bind(g), db.prepare("DELETE FROM players WHERE g=?").bind(g));
  }
  await db.batch(S);
  return { g: acc.g, fresh: 0 };
}

// returns {status?, ...} for the JSON answer; record(g) gives the player's record as the game shows it
export async function loginApi(path, b, env, g, record) {
  const db = env.DB, now = Date.now(), on = configured(env);
  if (path === "/api/login/begin") {
    const p = String(b.p || ""); if (!on.includes(p)) return { status: 400, err: "p" };
    const st = rand(), sec = rand();
    await db.batch([db.prepare("DELETE FROM auth WHERE at<?").bind(now - STATE_MS), db.prepare("INSERT INTO auth(st,g,p,app,sec,at) VALUES(?,?,?,?,?,?)").bind(st, g, p, b.app ? 1 : 0, sec, now)]);
    const q = p === "kakao" ? ["https://kauth.kakao.com/oauth/authorize", { client_id: env.KAKAO_REST_KEY }]
      : p === "google" ? ["https://accounts.google.com/o/oauth2/v2/auth", { client_id: env.GOOGLE_ID, scope: "openid profile", prompt: "select_account" }]
      : ["https://appleid.apple.com/auth/authorize", { client_id: WEB_ID, scope: "name", response_mode: "form_post" }];
    return { url: q[0] + "?" + new URLSearchParams({ response_type: "code", redirect_uri: cb(p), state: st, ...q[1] }), sec };
  }
  let u, gg = g;
  if (path === "/api/login/finish") {
    const r = await db.prepare("DELETE FROM auth WHERE code=? AND sec=? AND at>=? RETURNING g, res").bind(String(b.code || "-"), String(b.sec || "-"), now - STATE_MS).first();
    if (!r || !r.res) return { status: 400, err: "code" };
    u = JSON.parse(r.res); gg = r.g;
  } else if (path === "/api/login/apple") {
    if (!on.includes("apple") || !b.ac) return { status: 400, err: "apple" };
    u = await appleUser(env, String(b.ac).slice(0, 600), APP_ID, String(b.n || "").slice(0, 40));
  } else return { status: 404, err: "path" };
  const l = await link(db, gg, u, now);
  return { g: l.g, fresh: l.fresh, name: String(u.name).slice(0, 40), rec: await record(l.g) };
}

// the provider sends the player back here
export async function loginCallback(req, url, env) {
  const p = url.pathname.slice(9), q = req.method === "POST" ? new URLSearchParams(await req.text()) : url.searchParams;
  const row = await env.DB.prepare("SELECT * FROM auth WHERE st=? AND p=? AND code IS NULL AND at>=?").bind(q.get("state") || "-", p, Date.now() - STATE_MS).first();
  const back = c => new Response(null, { status: 302, headers: { location: row && row.app ? "snowrace://login?c=" + c : WEB + "#login=" + c, "cache-control": "no-store" } });
  const code = q.get("code"); if (!row || !code) return back("");
  try {
    let name = ""; if (p === "apple") try { name = JSON.parse(q.get("user") || "{}").name?.firstName || ""; } catch (e) {}
    const u = p === "kakao" ? await kakaoUser(env, code) : p === "google" ? await googleUser(env, code) : await appleUser(env, code, WEB_ID, name), c = rand();
    const r = await env.DB.prepare("UPDATE auth SET code=?, res=? WHERE st=? AND code IS NULL").bind(c, JSON.stringify(u), row.st).run();
    return back(r.meta.changes ? c : "");
  } catch (e) { console.error("login", p, e.message); return back(""); }
}

// account deletion also ends the connection at Kakao / Apple
export async function unlink(db, env, g) {
  const a = await db.prepare("SELECT * FROM accounts WHERE g=?").bind(g).first(); if (!a) return;
  try {
    if (a.p === "kakao" && env.KAKAO_ADMIN_KEY) await form("https://kapi.kakao.com/v1/user/unlink", { target_id_type: "user_id", target_id: a.sub }, { authorization: "KakaoAK " + env.KAKAO_ADMIN_KEY });
    if (a.p === "apple" && a.rt) await form("https://appleid.apple.com/auth/revoke", { client_id: a.cid, client_secret: await appleSecret(env, a.cid), token: a.rt, token_type_hint: "refresh_token" });
  } catch (e) { console.error("unlink", a.p, e.message); }
}
