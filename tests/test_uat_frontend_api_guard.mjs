// Offline-only regression against the exact reviewed frontend blob.
// Run: node --experimental-vm-modules tests/test_uat_frontend_api_guard.mjs /path/to/original/src/lib/api.ts
import assert from "node:assert/strict";
import { readFileSync, mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { stripTypeScriptTypes } from "node:module";
import vm from "node:vm";

const original = readFileSync(resolve(process.argv[2]), "utf8");
const blob = (s) => createHash("sha1").update("blob " + Buffer.byteLength(s) + "\0").update(s).digest("hex");
assert.equal(blob(original), "3ab6823b386d255c2e6877a60e115a6c8ffdd630", "review a newer base before applying");
const patch = fileURLToPath(new URL("../docs/UAT_FRONTEND_API_ISOLATION.patch", import.meta.url));
const root = mkdtempSync(join(tmpdir(), "kiaro-guard-"));
let patched;
try {
  mkdirSync(join(root, "src/lib"), {recursive:true});
  writeFileSync(join(root, "src/lib/api.ts"), original);
  execFileSync("git", ["apply", "--check", patch], {cwd:root});
  execFileSync("git", ["apply", patch], {cwd:root});
  patched = readFileSync(join(root, "src/lib/api.ts"), "utf8");
} finally { rmSync(root, {recursive:true, force:true}); }
assert.equal(blob(patched), "ce251d358c7e66b957973959f2ea5b1b1e7beb16");

const sentinel = "https://uat-api-not-configured.invalid";
const simulated = "https://isolated-uat.example.invalid";
let cases = 0;
async function load(src, configured, activeToken = "synthetic-token") {
  const calls = [], logs = [], redirects = [];
  let reads = 0;
  const context = vm.createContext({
    URL, Headers, FormData,
    window: {location:{pathname:"/practice",assign:(v)=>redirects.push(v)},
      localStorage:{getItem:()=>"synthetic-token"}},
    console: {log:(...v)=>logs.push(v)},
    fetch: async (target, options) => {
      calls.push({target, options});
      return {ok:true, json:async()=>({ok:true})};
    }
  });
  const auth = new vm.SyntheticModule(["getToken"], function() {
    this.setExport("getToken", () => { reads++; return activeToken; });
  }, {context});
  const module = new vm.SourceTextModule(stripTypeScriptTypes(src), {
    context, initializeImportMeta(meta) { meta.env={VITE_UAT_API_BASE_URL:configured}; }
  });
  await module.link((specifier) => {assert.equal(specifier, "@/lib/auth"); return auth;});
  await module.evaluate();
  return {api:module.namespace, calls, logs, redirects, reads:()=>reads};
}

// Reproduce the two existing defects using stubs only; no real endpoints contacted.
const before = await load(original, simulated);
await before.api.apiFetch("https://unapproved.example.invalid/private");
assert.equal(before.calls[0].options.headers.get("Authorization"), "Bearer synthetic-token");
assert.equal(before.logs[0][1], "synthetic-token");
cases += 2;

for (const configured of ["", simulated, "https://kiarolabs.com", "https://kiarolabs-membership-service.onrender.com.",
  "https://user:pass@example.invalid", "http://isolated-uat.example.invalid", "not-a-url", "https://other.example.invalid"]) {
  const probe = await load(patched, configured);
  assert.equal(probe.api.API_BASE, sentinel);
  const a=probe.api;
  const operations=[
    ()=>a.apiFetch(simulated+"/me"), ()=>a.apiFetch(sentinel+"/me"),
    ()=>a.registerUser("student@example.invalid","test-only"), ()=>a.loginUser("student@example.invalid","test-only"),
    ()=>a.requestPasswordReset("student@example.invalid"), ()=>a.resetPasswordDirect("student@example.invalid","test-only"),
    ()=>a.resetPasswordWithToken("test-only","test-only"), ()=>a.fetchMe("test-only"),
    ()=>a.adminResetUserPassword("test-only","test-only"), ()=>a.adminBulkResetUserPasswords([1],"test-only"),
    ()=>a.adminBulkSetUserApps([],["spelling"])
  ];
  for (const op of operations) { await assert.rejects(op, /Isolated UAT API not enabled/); cases++; }
  assert.equal(probe.calls.length,0); assert.equal(probe.reads(),0);
  assert.equal(probe.redirects.length,0); assert.equal(probe.logs.length,0);
  assert.equal(a.getAuthToken(false),"synthetic-token");
  assert.equal(probe.logs.length,0); cases++;
}

// Future-origin behavior is tested with a source-local test-only override on an invalid TLD.
// The committed patch has an EMPTY allowlist, not the override.
const future = patched.replace("new Set<string>();", 'new Set<string>(["https://isolated-uat.example.invalid"]);');
assert.notEqual(future, patched);
const probe=await load(future, simulated);
const a=probe.api;
assert.equal(a.API_BASE, simulated);
for (const target of [
  "https://different.example.invalid/me", "https://isolated-uat.example.invalid./me",
  "https://isolated-uat.example.invalid:444/me", "http://isolated-uat.example.invalid/me",
  "https://user:pass@isolated-uat.example.invalid/me", simulated+"/me#fragment", "/me", "not-a-url"
]) { await assert.rejects(()=>a.apiFetch(target), /UAT API target/); cases++; }
assert.equal(probe.calls.length,0); assert.equal(probe.reads(),0);
await a.apiFetch(simulated+"/me",{redirect:"follow",credentials:"include"});
assert.equal(probe.calls[0].target,simulated+"/me");
assert.equal(probe.calls[0].options.redirect,"error");
assert.equal(probe.calls[0].options.credentials,"omit");
assert.equal(probe.calls[0].options.headers.get("Authorization"),"Bearer synthetic-token");
assert.equal(probe.logs.length,0); cases++;
for (const config of [simulated+"/path",simulated+"?query=1",simulated+"#fragment",simulated+":444"]) {
  const bad = await load(future, config);
  assert.equal(bad.api.API_BASE,sentinel); cases++;
}
// This source-local synthetic origin is never committed to the allowlist.
// The original API allowed the four self-service identity methods to issue
// requests (mock only); the hardened API blocks them even after an origin is
// separately approved, before auth reads or any request.
const identityOps = a=>[
  ()=>a.registerUser("student@example.invalid","test-only"),
  ()=>a.requestPasswordReset("student@example.invalid"),
  ()=>a.resetPasswordDirect("student@example.invalid","test-only"),
  ()=>a.resetPasswordWithToken("test-only","test-only")
];
const oldIdentity=await load(original,simulated);
for(const op of identityOps(oldIdentity.api)){await op();cases++;}
assert.deepEqual(oldIdentity.calls.map(c=>new URL(c.target).pathname),["/register","/auth/request-reset","/auth/reset-password-direct","/auth/reset-password"]);
const identityProbe=await load(future,simulated),i=identityProbe.api;
for(const op of identityOps(i)){
  await assert.rejects(op,/Self-service identity changes are disabled/);cases++;
}
for(const route of ["/register","/auth/request-reset","/auth/reset-password-direct","/auth/reset-password"]){
  for(const path of [route,route+"/",route+"?ignored=1",route.toUpperCase(),route.replace(/-/g,"%2D"),"/%2F"+route.slice(1),"/temporary%2F.."+route,route.replace(/\/auth\//,"/auth%2F")]){
    for(const method of ["GET","POST"]){
      await assert.rejects(()=>i.apiFetch(simulated+path,{method,body:method==="POST"?"{}":undefined}),/Self-service identity changes are disabled/);
      cases++;
    }
  }
}
assert.equal(identityProbe.calls.length,0);assert.equal(identityProbe.reads(),0);assert.equal(identityProbe.redirects.length,0);
await i.loginUser("student@example.invalid","test-only");
await i.fetchMe("synthetic-token");
await i.apiFetch(simulated+"/practice/spelling/courses?note=%2Fregister");
assert.deepEqual(identityProbe.calls.map(c=>new URL(c.target).pathname),["/login","/me","/practice/spelling/courses"]);
assert.equal(identityProbe.calls[0].options.credentials,"omit");
assert.equal(identityProbe.calls[1].options.headers.Authorization,"Bearer synthetic-token");
cases+=3;


// Authenticated transport must not let caller-provided headers select another
// persona's bearer. A mismatch denies the request, never silently substitutes
// the current account and executes a queued action on its behalf.
const current = await load(future, simulated, "current-synthetic-token");
const candidates = [
  {Authorization:"Bearer old-synthetic-token"},
  {authorization:"Bearer old-synthetic-token"},
  new Headers({Authorization:"Bearer old-synthetic-token"}),
  [["Authorization","Bearer current-synthetic-token"],["authorization","Bearer old-synthetic-token"]],
  {Authorization:"Basic synthetic"},
  {Authorization:""},
];
for (const headers of candidates) {
  for (const redirectOnMissingAuth of [true,false]) {
    await assert.rejects(()=>current.api.apiFetch(simulated+"/practice/spelling/submit",{
      method:"POST",body:"{}",headers,redirectOnMissingAuth
    }), /UAT request session changed/);
    cases++;
  }
}
assert.equal(current.calls.length,0);
for (const headers of [undefined,{"aUtHoRiZaTiOn":"Bearer current-synthetic-token"},new Headers({Authorization:"Bearer current-synthetic-token"})]) {
  const count=current.calls.length;
  await current.api.apiFetch(simulated+"/practice/spelling/courses",{headers});
  assert.equal(current.calls.length,count+1);
  assert.equal(current.calls.at(-1).options.headers.get("Authorization"),"Bearer current-synthetic-token");
  assert.equal(current.calls.at(-1).options.credentials,"omit");
  assert.equal(current.calls.at(-1).options.redirect,"error");
  cases++;
}
const noSession=await load(future,simulated,null);
await assert.rejects(()=>noSession.api.apiFetch(simulated+"/practice/spelling/submit",{
  method:"POST",body:"{}",redirectOnMissingAuth:false,headers:{Authorization:"Bearer old-synthetic-token"}
}), /UAT request session changed/);
assert.equal(noSession.calls.length,0); assert.equal(noSession.redirects.length,0); cases++;
await assert.rejects(()=>noSession.api.apiFetch(simulated+"/practice/spelling/courses"),/Not authenticated/);
assert.equal(noSession.calls.length,0); assert.deepEqual(noSession.redirects,["/login"]); cases++;
// Preserve anonymous requests when explicitly requested, without credentials.
await noSession.api.apiFetch(simulated+"/practice/spelling/courses",{redirectOnMissingAuth:false});
assert.equal(noSession.calls.at(-1).options.headers.has("Authorization"),false);cases++;
// The dedicated /me proof must still work before login stores its candidate;
// permission promotion is handled by authenticateUatPersona, not fetchMe.
await noSession.api.fetchMe("candidate-synthetic-token");
assert.equal(noSession.calls.at(-1).target,simulated+"/me");
assert.equal(noSession.calls.at(-1).options.headers.Authorization,"Bearer candidate-synthetic-token");cases++;

// Deny the exact inspected commerce reporting endpoints before bearer access,
 // regardless of method, case, decoded slash, normalized dot path or query.
const commerce=await load(future,simulated);
for(const path of [
  "/admin/purchases/events",
  "/admin/purchases/events?student_email=synthetic%40example.invalid",
  "/admin/purchases/events/export.csv",
  "/ADMIN//PURCHASES/Events/EXPORT.CSV/",
  "/admin%2Fpurchases%2Fevents",
  "/admin%5Cpurchases%5Cevents%5Cexport.csv?x=1",
  "/admin/purchases/other/../events/export.csv",
  "/admin/purchases/other%2F..%2Fevents",
]){
  for(const method of ["GET","POST","DELETE"]){
    await assert.rejects(()=>commerce.api.apiFetch(simulated+path,{method}),/Commerce reporting is disabled in isolated UAT/);cases++;
  }
}
assert.equal(commerce.calls.length,0);assert.equal(commerce.reads(),0);assert.equal(commerce.redirects.length,0);
console.log("PASS: "+cases+" offline cases (including 6 baseline defect reproductions; no network)");
