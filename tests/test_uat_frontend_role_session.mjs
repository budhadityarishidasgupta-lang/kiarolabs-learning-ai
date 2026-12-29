// Offline executable regression for six reviewed role-session source blobs plus the prior API boundary patch.
// Run with Node 24: node --experimental-vm-modules tests/test_uat_frontend_role_session.mjs /path/to/original/frontend
import assert from "node:assert/strict";
import { readFileSync, mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { stripTypeScriptTypes } from "node:module";
import vm from "node:vm";

const pins = {
  "src/lib/api.ts": ["3ab6823b386d255c2e6877a60e115a6c8ffdd630", "4a5f4ea8351957bd02760fe1b5f6432b1caf6feb"],
  "src/lib/auth.ts": ["0806bb572dcd80339a5c442102366f98196a18d4", "56eef6bb18caac7cdacd3fe01e082939b2185e2b"],
  "src/lib/access.ts": ["e13ee04c5b784ddd9480a2c553e58aba8fdfe639", "cfc02c7761974f7e76a885eca18d17a4c9b1fefa"],
  "src/pages/Login.tsx": ["3478596a700c2c3fe20f74b4d0562ab3f045c284", "38f562b2427d9bde749eb7d4a18b6a993ee480b0"],
  "src/pages/Admin.tsx": ["074f19e07425829370067956aa63bfdf211da1fd", "6530dceadaa197cdf59c426e96645f54f75342bd"],
  "src/pages/AdminComprehensionUpload.tsx": ["f10ea91e28d27c1711f8fe9f941a71c4860d9b39", "87fc7a200732ae055001ddc20b64a4d97891f9aa"],
  "src/pages/AdminGrammarUpload.tsx": ["ba804dfeaddddc8853ac9805c498ed0972e3e5b6", "087ec123ca531dda46626e986d50e4dd156db483"]
};
const original = {}, patched = {};
const blob = (s) => createHash("sha1").update("blob " + Buffer.byteLength(s) + "\0").update(s).digest("hex");
const patch = fileURLToPath(new URL("../docs/UAT_FRONTEND_ROLE_SESSION_ISOLATION.patch", import.meta.url));
const apiPatch = fileURLToPath(new URL("../docs/UAT_FRONTEND_API_ISOLATION.patch", import.meta.url));
const root = mkdtempSync(join(tmpdir(), "kiaro-role-guard-"));
try {
  for (const [path, [expected]] of Object.entries(pins)) {
    original[path] = readFileSync(resolve(process.argv[2],path), "utf8");
    assert.equal(blob(original[path]), expected, "Review newer base before applying: "+path);
    mkdirSync(dirname(join(root,path)), {recursive:true});
    writeFileSync(join(root,path),original[path]);
  }
  execFileSync("git", ["apply", "--check", apiPatch, patch], {cwd:root});
  execFileSync("git", ["apply", apiPatch, patch], {cwd:root});
  for (const [path, [,expected]] of Object.entries(pins)) {
    patched[path] = readFileSync(join(root,path),"utf8");
    assert.equal(blob(patched[path]),expected,path);
  }
} finally { rmSync(root,{recursive:true,force:true}); }

let baseline = 0, repair = 0;
const authPath = "src/lib/auth.ts", accessPath = "src/lib/access.ts", loginPath = "src/pages/Login.tsx";
const routes = Object.keys(pins).filter(p=>p.startsWith("src/pages/Admin"));
const legacyEmail = original[accessPath].match(/const TEST_USER_EMAIL = "([^"]+)";/)[1];
const email = "persona@example.invalid";
const bearer = "synthetic-token";
const identity = (role, address=email)=>({email:address,role});
const tick = ()=>new Promise(resolve=>setImmediate(resolve));
const fail = async()=>{throw new Error("synthetic outage");};
function deferred(){let resolve,reject;const promise=new Promise((yes,no)=>{resolve=yes;reject=no;});return {promise,resolve,reject};}
async function load(src, config="", fetch=()=>assert.fail("no network")) {
  const values = new Map();
  const storage = {
    getItem:key=>values.get(key)??null,
    setItem:(key,val)=>values.set(key,String(val)),
    removeItem:key=>values.delete(key),
  };
  const storageListeners=new Set();
  const window={location:{pathname:"/login",assign:()=>{}},
    addEventListener:(name,fn)=>{if(name==="storage")storageListeners.add(fn);}};
  function dispatchStorage(key,value,area=storage){
    if(area===storage){
      if(key===null)values.clear();
      else if(value===null)values.delete(key);
      else values.set(key,String(value));
    }
    for(const fn of storageListeners)fn({key,storageArea:area});
  }
  const ctx=vm.createContext({localStorage:storage, URL, Headers, FormData, fetch, window});
  const auth=new vm.SourceTextModule(stripTypeScriptTypes(src[authPath]),{context:ctx});
  await auth.link(()=>{throw Error("unexpected auth import");});await auth.evaluate();
  const access=new vm.SourceTextModule(stripTypeScriptTypes(src[accessPath]),{context:ctx});
  await access.link(specifier=>{assert.equal(specifier,"@/lib/auth");return auth;});
  await access.evaluate();
  const api=new vm.SourceTextModule(stripTypeScriptTypes(src["src/lib/api.ts"]),{
    context:ctx,initializeImportMeta(meta){meta.env={VITE_UAT_API_BASE_URL:config};}
  });
  await api.link(specifier=>{assert.equal(specifier,"@/lib/auth");return auth;});
  await api.evaluate();
  return {a:auth.namespace,b:access.namespace,api:api.namespace,storage,values,dispatchStorage};
}
const signin=async()=>({access_token:bearer});
function assertCleared(p){
  for(const key of ["access_token","kiarolabs_token","token","kiarolabs_user_email","kiarolabs_user_role"])assert.equal(p.storage.getItem(key),null);
  assert.equal(p.a.getToken(),null);
  assert.equal(p.b.isAdmin(),false);
}
function seed(p,role="admin",address=legacyEmail){
  p.a.storeToken("old-synthetic-token");
  p.b.storeUserEmail(address);
  p.b.storeUserRole(role);
}
function handler(src,p,loginUser,fetchMe){
  const text=src[loginPath];
  const start=text.indexOf("onSubmit={async (e) => {")+"onSubmit={".length;
  const end=text.indexOf("                  }}",start);
  assert.ok(start>10&&end>start,"exact Login handler found");
  const errors=[],nav=[];
  const h=vm.runInNewContext(stripTypeScriptTypes("("+text.slice(start,end)+"})"),{
    email,password:"test-only",loginUser,fetchMe,localStorage:p.storage,storeToken:p.a.storeToken,
    storeUserEmail:p.b.storeUserEmail,storeUserRole:p.b.storeUserRole,authenticateUatPersona:p.b.authenticateUatPersona,
    setError:x=>errors.push(x),navigate:x=>nav.push(x),getPurchaseIntent:()=>null,
    clearPurchaseIntent:()=>{},window:{open:()=>assert.fail("no external open")},
  });
  return {run:()=>h({preventDefault(){}}),errors,nav};
}
function mountGuard(src,path,p,fetchMe){
  const text=src[path];
  const marker="  useEffect(() => {\n    let cancelled = false;";
  const begin=text.indexOf(marker);
  const close=text.indexOf("  }, [navigate",begin);
  const end=text.indexOf(");",close)+2;
  assert.ok(begin>=0&&close>begin&&end>close,"exact route effect found");
  const nav=[],states=[],token=p.a.getToken(),revision=p.a.getSessionRevision?.();
  let cleanup;
  const context={token,revision,fetchMe,localStorage:p.storage,getToken:p.a.getToken,
    getSessionRevision:p.a.getSessionRevision,isAdmin:p.b.isAdmin,verifyAdminSession:p.b.verifyAdminSession,
    storeUserEmail:p.b.storeUserEmail,storeUserRole:p.b.storeUserRole,
    setCanAccess:x=>states.push(x),setVerified:x=>states.push(x),
    navigate:x=>nav.push(x),useEffect:fn=>{cleanup=fn();}};
  vm.runInNewContext(text.slice(begin,end),context);
  if(src===patched){
    assert.ok(text.includes("if (!token || verified?.token !== token || verified?.revision !== revision) return null;"),"render bound to verified token and revision");
    assert.ok(!text.includes("if (isAdmin())"),"no privileged cache shortcut");
  }
  return {states,nav,cleanup};
}

// Reproduce defects in the existing exact source, using only mocked storage/callbacks.
{
  const p=await load(original);seed(p,"student");
  assert.equal(p.b.isAdmin(),true);assert.equal(p.b.hasAccess(false),true);baseline++;
  const h=handler(original,p,signin,fail);await h.run();
  assert.equal(p.a.getToken(),bearer);assert.equal(p.b.getUserEmail(),legacyEmail);assert.equal(h.nav.length,0);baseline++;
  for(const route of routes){
    let calls=0;const g=mountGuard(original,route,p,async()=>{calls++;return identity("student");});
    await tick();assert.equal(calls,0);assert.equal(g.states.at(-1),true);baseline++;
  }
}

// Successful mocked isolated identity for all three distinct roles; no token persisted before /me.
for(const role of ["student","teacher","admin"]){
  const p=await load(patched);seed(p);
  assert.equal(p.b.isAdmin(),false);assert.equal(p.b.isTestUser(),false);assert.equal(p.b.hasAccess(false),false);
  const h=handler(patched,p,signin,async token=>{
    assert.equal(token,bearer);assertCleared(p);return identity(role);
  });
  await h.run();assert.deepEqual(h.nav,["/dashboard"]);
  assert.equal(p.a.getToken(),bearer);assert.equal(p.b.getUserRole(),role);
  assert.equal(p.b.isAdmin(),role==="admin");assert.equal(p.b.hasAccess(false),role==="admin");repair++;
  p.a.logout();assertCleared(p);p.b.storeUserRole("admin");p.b.storeUserEmail(legacyEmail);
  assert.equal(p.b.isAdmin(),false);repair++;
}

// Partial/invalid sign-in must not persist a token or inherit previous role.
const invalid=[
  [fail,async()=>identity("admin")],
  [async()=>({}),async()=>identity("admin")],
  [async()=>({access_token:" "}),async()=>identity("admin")],
  [signin,fail],
  [signin,async()=>({email,role:"owner"})],
  [signin,async()=>({role:"admin"})],
  [signin,async()=>identity("admin","different@example.invalid")],
  [signin,async()=>identity("ADMIN")],
];
for(const [login,me] of invalid){
  const p=await load(patched);seed(p);const h=handler(patched,p,login,me);await h.run();
  assertCleared(p);assert.equal(h.nav.length,0);assert.equal(h.errors.at(-1),"Unable to verify isolated UAT sign-in");repair++;
}

// Partial browser storage failure rolls back the credentials and cached role.
{
  const p=await load(patched);seed(p);
  const write=p.storage.setItem;
  p.storage.setItem=(key,value)=>{if(key==="kiarolabs_user_role")throw Error("synthetic storage failure");return write(key,value);};
  await assert.rejects(()=>p.b.authenticateUatPersona(email,"test-only",signin,async()=>identity("admin")),/Unable to verify/);
  assertCleared(p);repair++;
}

// Read failures cannot make a locally cached role authoritative.
{
  const p=await load(patched);seed(p);
  p.storage.getItem=()=>{throw Error("synthetic storage read failure");};
  assert.equal(p.a.getToken(),null);assert.equal(p.b.isAdmin(),false);
  assert.equal(await p.b.verifyAdminSession("old-synthetic-token",async()=>assert.fail("no identity request")),false);repair++;
}

// A pending login cannot restore a session after logout or run concurrently.
{
  const p=await load(patched);const d=deferred();
  const active=p.b.authenticateUatPersona(email,"test-only",signin,()=>d.promise);
  await tick();await assert.rejects(()=>p.b.authenticateUatPersona(email,"test-only",signin,async()=>identity("admin")),/already in progress/);
  p.a.logout();d.resolve(identity("admin"));await assert.rejects(active,/Unable to verify/);assertCleared(p);repair++;
}

// Every privileged route must check /me, bind its result to a token/revision, and deny on outage.
for(const route of routes){
  for(const role of ["student","teacher","admin","owner",null]){
    const p=await load(patched);seed(p);let calls=0;
    const g=mountGuard(patched,route,p,async()=>{calls++;if(!role)throw Error("outage");return identity(role);});
    assert.equal(g.states[0],null);await tick();assert.equal(calls,1);
    if(role==="admin"){
      assert.equal(g.states.at(-1).token,"old-synthetic-token");
      assert.equal(g.states.at(-1).revision,p.a.getSessionRevision());
      assert.equal(g.nav.length,0);
    }else{
      assert.equal(g.states.at(-1),null);assert.deepEqual(g.nav,["/"]);assert.equal(p.b.isAdmin(),false);
    }repair++;
  }
  // Missing token, and a response from an old session after replacement, cannot mount admin.
  {
    const p=await load(patched);let calls=0;const g=mountGuard(patched,route,p,async()=>{calls++;return identity("admin");});
    await tick();assert.equal(calls,0);assert.equal(g.states.at(-1),null);assert.deepEqual(g.nav,["/login"]);repair++;
  }
  {
    const p=await load(patched);seed(p);const d=deferred();const g=mountGuard(patched,route,p,()=>d.promise);
    p.a.logout();p.a.storeToken("replacement-synthetic-token");d.resolve(identity("admin"));await tick();
    assert.equal(g.states.at(-1),null);assert.equal(p.b.isAdmin(),false);assert.equal(p.a.getToken(),"replacement-synthetic-token");repair++;
  }
  {
    const p=await load(patched);seed(p);const d=deferred();const g=mountGuard(patched,route,p,()=>d.promise);
    p.a.storeToken("old-synthetic-token");d.resolve(identity("admin"));await tick();
    assert.equal(g.states.at(-1),null);assert.equal(p.b.isAdmin(),false);repair++;
  }
}
// Local writes and relevant cross-tab events must invalidate subscribers.
// Cache hints, unrelated keys, and sessionStorage events are not session changes.
{
  const p=await load(patched), seen=[];
  const unsubscribe=p.a.subscribeSessionRevision(()=>seen.push([p.a.getSessionRevision(),p.a.getToken()]));
  p.a.storeToken(bearer);
  assert.deepEqual(seen,[[1,bearer]]);
  for(const key of ["kiarolabs_user_role","kiarolabs_user_email","unrelated"]){
    p.dispatchStorage(key,"ignored");assert.equal(p.a.getSessionRevision(),1);
  }
  p.dispatchStorage("access_token","ignored",{});
  p.dispatchStorage(null,null,{});
  assert.equal(p.a.getSessionRevision(),1);
  for(const key of ["access_token","kiarolabs_token","token"]){
    p.dispatchStorage(key,"other-synthetic-token");
  }
  assert.equal(p.a.getSessionRevision(),4);
  p.dispatchStorage(null,null);
  assert.deepEqual(seen.at(-1),[5,null]);
  p.a.storeToken(bearer);p.a.logout();
  assert.deepEqual(seen.slice(-2),[[6,bearer],[7,null]]);
  unsubscribe();
  p.a.storeToken(bearer);assert.equal(seen.length,7);
  repair++;
}

// Even a failed local storage mutation must invalidate the previous view.
for(const operation of ["storeToken","logout"]){
  const p=await load(patched);seed(p);const revision=p.a.getSessionRevision();
  let notified=0;p.a.subscribeSessionRevision(()=>notified++);
  const method=operation==="storeToken"?"setItem":"removeItem";
  p.storage[method]=()=>{throw Error("synthetic blocked storage");};
  assert.throws(()=>p.a[operation](bearer),/blocked storage/);
  assert.equal(p.a.getSessionRevision(),revision+1);assert.equal(notified,1);repair++;
}

// Delayed stale /me response after a cross-tab token ABA must not authorize.
{
  const p=await load(patched);seed(p);
  const d=deferred();const pending=p.b.verifyAdminSession("old-synthetic-token",()=>d.promise);
  p.dispatchStorage("access_token","other-synthetic-token");
  p.dispatchStorage("access_token","old-synthetic-token");
  d.resolve(identity("admin"));
  assert.equal(await pending,false);assert.equal(p.b.isAdmin(),false);repair++;
}
// Already-verified admin cannot retain the authority after a cross-tab ABA.
{
  const p=await load(patched);seed(p);
  assert.equal(await p.b.verifyAdminSession("old-synthetic-token",async()=>identity("admin")),true);
  assert.equal(p.b.isAdmin(),true);
  p.dispatchStorage("access_token","other-synthetic-token");
  p.dispatchStorage("access_token","old-synthetic-token");
  assert.equal(p.b.isAdmin(),false);
  assert.equal(await p.b.verifyAdminSession("old-synthetic-token",async()=>identity("student")),false);
  assert.equal(p.b.isAdmin(),false);repair++;
}
// A pending login must not overwrite a different tab's replacement session.
{
  const p=await load(patched);const d=deferred();
  const active=p.b.authenticateUatPersona(email,"test-only",signin,()=>d.promise);
  await tick();
  p.dispatchStorage("access_token","replacement-synthetic-token");
  d.resolve(identity("admin"));await assert.rejects(active,/Unable to verify/);
  assert.equal(p.a.getToken(),"replacement-synthetic-token");assert.equal(p.b.isAdmin(),false);repair++;
}
// Test the actual route effects and statically pin the reactive keyed remount.
// This is not a React/browser mount test; server authorization remains mandatory.
for(const route of routes){
  const name=route.split("/").at(-1).replace(".tsx","");
  assert.ok(patched[route].includes("useSyncExternalStore(subscribeSessionRevision, getSessionRevision, getSessionRevision)"));
  assert.ok(patched[route].includes("<"+name+"Session key={revision}"));
  if(name==="AdminGrammarUpload")assert.ok(patched[route].includes("Session key={revision} {...props}"));
  const p=await load(patched);seed(p);const d=deferred();
  const g=mountGuard(patched,route,p,()=>d.promise);
  let notified=0;const unsubscribe=p.a.subscribeSessionRevision(()=>notified++);
  p.dispatchStorage("access_token","other-synthetic-token");
  p.dispatchStorage("access_token","old-synthetic-token");
  assert.equal(notified,2);
  d.resolve(identity("admin"));await tick();
  assert.equal(g.states.at(-1),null);assert.equal(p.b.isAdmin(),false);
  unsubscribe();repair++;
}

// Both staged patches together: default remains disconnected. No token/network access.
{
  const p=await load(patched,"https://isolated-uat.example.invalid");seed(p);
  assert.equal(p.api.API_BASE,"https://uat-api-not-configured.invalid");
  const h=handler(patched,p,p.api.loginUser,p.api.fetchMe);await h.run();
  assertCleared(p);assert.equal(h.nav.length,0);repair++;
}

// The same exact API/login/access modules, using an in-memory test-only allowlist
// and mocked fetch, demonstrate the intended future login flow for each role.
// The real staged patch contains no allowed origin and no real network traffic.
const origin="https://isolated-uat.example.invalid";
const future={...patched,"src/lib/api.ts":patched["src/lib/api.ts"].replace("new Set<string>();",'new Set<string>(["https://isolated-uat.example.invalid"]);')};
assert.notEqual(future["src/lib/api.ts"],patched["src/lib/api.ts"]);
for(const role of ["student","teacher","admin"]){
  const events=[];
  let p;
  p=await load(future,origin,async(target,opts)=>{
    events.push(target);
    assertCleared(p);
    assert.equal(opts.redirect,"error");assert.equal(opts.credentials,"omit");
    if(target===origin+"/login"){
      assert.equal(opts.method,"POST");
      assert.deepEqual(JSON.parse(opts.body),{email,password:"test-only"});
      return {ok:true,json:async()=>({access_token:bearer})};
    }
    assert.equal(target,origin+"/me");
    assert.equal(new Headers(opts.headers).get("Authorization"),"Bearer "+bearer);
    return {ok:true,json:async()=>identity(role)};
  });
  seed(p);
  const h=handler(future,p,p.api.loginUser,p.api.fetchMe);await h.run();
  assert.deepEqual(events,[origin+"/login",origin+"/me"]);
  assert.deepEqual(h.nav,["/dashboard"]);
  assert.equal(p.a.getToken(),bearer);assert.equal(p.b.getUserRole(),role);
  assert.equal(p.b.isAdmin(),role==="admin");repair++;
}
console.log("PASS: "+baseline+" baseline defect reproductions and "+repair+" repair cases (no network, no browser/real identity)");
