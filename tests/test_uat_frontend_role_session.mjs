// Offline executable regression for reviewed role-session source blobs plus the prior API boundary patch.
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
  "src/components/admin/PurchaseEventsTab.tsx": ["c4b8bd49f6a29045318094d82d57b71d98c6610e", "0215c99831b2cad2b163c564c985bbbfe3dea998"],
  "src/components/admin/ManagePrintablePapersTab.tsx": ["61294a1bc24857bacb9bda39dfbaef368b41b858", "b7c27b046f7484af0c0c35b1d6e423da9a0de5af"],
  "src/components/admin/ContentIngestionTab.tsx": ["fd145df0afd3a2bb8b567a413b12476b642d9cec", "8346a75ed4e333d8a382a4e7edd58e670d311a4e"],
  "src/components/admin/CurriculumAdminTab.tsx": ["2e034a870041139dcaa4458e247b57789b603630", "aba3b14cae0e125afb627e3feb1a5fd5b06400f8"],
  "src/lib/api.ts": ["3ab6823b386d255c2e6877a60e115a6c8ffdd630", "ce251d358c7e66b957973959f2ea5b1b1e7beb16"],
  "src/lib/auth.ts": ["0806bb572dcd80339a5c442102366f98196a18d4", "e1cddb606494c32c51ac015c7042701d3a80ac32"],
  "src/lib/access.ts": ["e13ee04c5b784ddd9480a2c553e58aba8fdfe639", "0f64c4762a8c712576d38e07f7f2d55200b758a5"],
  "src/pages/Login.tsx": ["3478596a700c2c3fe20f74b4d0562ab3f045c284", "53901dbe10d5a85ed0c277a6db055343ba506884"],
  "src/pages/Admin.tsx": ["074f19e07425829370067956aa63bfdf211da1fd", "b70af7aa1d650cc0c7fd052684f9ee7c69cc8258"],
  "src/pages/AdminComprehensionUpload.tsx": ["f10ea91e28d27c1711f8fe9f941a71c4860d9b39", "87fc7a200732ae055001ddc20b64a4d97891f9aa"],
  "src/pages/AdminGrammarUpload.tsx": ["ba804dfeaddddc8853ac9805c498ed0972e3e5b6", "087ec123ca531dda46626e986d50e4dd156db483"],
  "src/pages/AdminMathsUpload.tsx": ["9107302408df483f706951d6c6f0440e60a50499", "76e88457acde83124164bf65a9a948d98b7c7e4d"],
  "src/pages/AdminNVRUpload.tsx": ["99a0fc181f3ff56a100e0e25fa0a484944111554", "81d5e928b509750e2192e2abdd50a5ef20ce94dd"],
  "src/pages/SpellingSprintSession.tsx": ["fdc068885cef2c27f1dd924b5e4c8b0a1268bfd9", "f192b8fee8a76dea019e576d43e50faf522f5d31"],
  "src/pages/WordSprintSession.tsx": ["cab9ddd6233b4ffeb38eef429252c257ff44300f", "8f0914550c1b17f8f87fc65192335e32931350f3"],
  "src/components/practice/MicroChallengeFlow.tsx": ["ece89d054c64f91a18376b23d4356bfddd0dd1d4", "3d13f3aadbef1cc4cc7422bb032b641d0db0f91b"],
  "src/components/practice/WordSprintMicroChallenge.tsx": ["ade7d290f09f571b3717ca8261903638878eb6df", "c534473b5c47f11b9d0df05edf4efc50146f3a39"],
  "src/components/practice/WordSprintCurriculumRail.tsx": ["e6407e5d0ec10c3dabb9e875172323196d8beec3", "d9d2131ac43681b7dce43ff70c36228e1d6879ef"],
  "src/pages/PracticeSession.tsx": ["a8a2e295914d96b061159820a28e70f800f270d4", "af2381715eed2e301b205367103d613222bf101a"],
  "src/hooks/useDashboardData.ts": ["31444fa614207df7ca5848e8d32ba361844b8925", "c940e58ff92ddd0206ca9f7293946b7c5cd55315"],
  "src/components/practice/MathSprintCurriculumRail.tsx": ["f4d61fb663f2b54a13eddacc4051eabdd008af68", "be19ebbc9af7e03ad9a92b9f7cfb2a4c4ca34070"],
  "src/pages/Dashboard.tsx": ["a56cf64a732c15dd3322ccd701567320cda093e3", "521584d66c7c53e7efdcc6c7847c645eddc653ab"],
  "src/pages/ComprehensionSprintSession.tsx": ["2528d5a847200f25e3bfe9fbc81037acfca63f14", "67778291ff59d035959f2ca049b00e604315f72e"],
  "src/pages/GrammarSprintSession.tsx": ["dbdbe14f9773a7e6bb6414344d49022f4f72dc43", "18435a6e5a700449ebe3a966d1c015c1ec340857"],
  "src/pages/Account.tsx": ["ef6880fd208f5a933eb4e89a07bde0d1cb8b5736", "9bf95a32d7932c810ba7311ff047ec3bc9c5b49e"],
  "src/App.tsx": ["a03f9e4dc580ab0c8ba05028659c9d3c8d51113e", "53dc6ffac32376de79d56b7390c087a863d99954"],
  "src/pages/PrintableUpload.tsx": ["691cd9828ab7b771819fef66b0aabf0a400b532d", "4722cd8c6d5320dc48b04d418908dc7bc4cac231"],
  "src/pages/DashboardInsights.tsx": ["79746953f1d4407e436208e861b5315cb2590fd6", "f4b9a8f6e743bfe9396adcf2a96ba14797d51f56"],
  "src/pages/MyModules.tsx": ["a325e6fc5380c116062b6ff50aab4363c731707e", "b417c147aae36a41b363c6333885a8bc6f56cdba"],
  "src/pages/MathsMockTest.tsx": ["385c279287aab3979e46ff75aa6e2070ec297631", "79db0ac87ecb7944ac7196a70caea7cff11808b8"],
  "src/pages/MockExams.tsx": ["7182a5c2a2e88ac2cd54fd9357d09a35d9c71e9e", "2bae62ad322e292f1735755f25749ccf5e042fdf"],
  "src/pages/ModuleDetail.tsx": ["52113b94cb8079dee0511901c4d65827610e3236", "b07987593e684d14e1775a1c8056a946fe64880d"],
  "src/components/practice/ApiLessonCard.tsx": ["189ecda444a09429d04b71a5525061e6cb29fb47", "45b77353ae0e8008385c4d3ba874d8fe6d844dbb"],
  "src/lib/comprehension.ts": ["46d613b1857f7a7f9519a427e6570e54d2259102", "46d613b1857f7a7f9519a427e6570e54d2259102"],
  "src/pages/PracticeHub.tsx": ["4cd6efc14093fc88c4f7934a94f90443797c4009", "090a051b6eade80764ae07f12539e689fd0c9a56"],
  "src/components/practice/PracticeModuleCard.tsx": ["5f8b5e1172da51c7695bba49a6ddfc7bc353e3dd", "5f8b5e1172da51c7695bba49a6ddfc7bc353e3dd"],
  "src/pages/OnlinePractice.tsx": ["65d551bc03d7758031a7d372457e5dace77bdcd0", "943b2f5e82cca33dbdbc90d55e9c54e3c4b5a155"],
  "src/pages/Results.tsx": ["7cc1564dc0ac70a95283dfc75fa6435164281823", "608a5eeb62835e7d2aec1a9870ad719528b051c4"],
  "src/pages/PrintablePapers.tsx": ["d97cab59b4e709b59059e850254291d942c5d0a1", "dd65e8843df40ac2cef2f2a7fab12165966540c5"],
  "src/pages/PrintablePapersSubject.tsx": ["a96c695b82675eebe73080fabba4de3dc7d4dfab", "ebe7bd1e6a7b7e0ef91e4cb9decb223162a58d44"],
  "src/pages/PrintablePapersSet.tsx": ["05c74a4558f2a404687c441c4ed4cbfb132bdbe0", "aeb84fb741fb80f2e0e8dcc411560167c82e03be"],
  "src/lib/gumroadRedirect.ts": ["5802333beafbb5f521ffb212e9c0782a80a7407b", "8fab2dfb25ab5f3a34e55f479bef908a1e907e1a"],
  "src/lib/printablePurchaseReadiness.ts": ["34534b4de3bed68c7da7cac83c101ab4fb81e12c", "27530f9ff5eb2052eb02fd87d38e69828728c4b2"],
  "src/lib/printablePapersData.ts": ["b26c28c9dc1979135c284d24eadce1ddbb793326", "b26c28c9dc1979135c284d24eadce1ddbb793326"],
  "src/components/practice/PrintableSamplePreviewModal.tsx": ["cf7476704ba30256293b32ac5f7be869ff3783d7", "cf7476704ba30256293b32ac5f7be869ff3783d7"],
  "src/lib/purchaseIntent.ts": ["3fee69ef528bc3ff5008beaa854e7310529c3982", "3fee69ef528bc3ff5008beaa854e7310529c3982"],
  "src/components/Navbar.tsx": ["f301b081e4193d00171ad4e37bc1b69259e47d30", "59c54597a93d8bbbdf3daf29d34c5469ea442f40"],
  "src/lib/navConfig.ts": ["c948dbcdda4fb194e72a390de85247a9c5e1d8a4", "c948dbcdda4fb194e72a390de85247a9c5e1d8a4"],
  "src/components/layouts/ProductLayout.tsx": ["04d44d0e4fc3cfc780f3ba1ac8acb8012080e35b", "04d44d0e4fc3cfc780f3ba1ac8acb8012080e35b"],
  "src/components/PrintablePapersPreview.tsx": ["78f79c30e30866d970c2c7e862827a276adb8bd8", "b3c84889d772176c3ddfe82a2a74e80c5aff7704"],
  "src/pages/Index.tsx": ["13760c1f5439cac9009e3c7ca7a654da5b619703", "13760c1f5439cac9009e3c7ca7a654da5b619703"]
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
const managerPaths=["src/pages/AdminMathsUpload.tsx","src/pages/AdminNVRUpload.tsx"];
const routes = Object.keys(pins).filter(p=>p.startsWith("src/pages/Admin")&&!managerPaths.includes(p));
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
  const errors=[],nav=[],busy=[],mounted={current:true},loginInFlight={current:false};
  const h=vm.runInNewContext(stripTypeScriptTypes("("+text.slice(start,end)+"})"),{
    email,password:"test-only",loginUser,fetchMe,localStorage:p.storage,storeToken:p.a.storeToken,
    revision:p.a.getSessionRevision?.(),token:p.a.getToken(),mounted,loginInFlight,setBusy:v=>busy.push(v),
    storeUserEmail:p.b.storeUserEmail,storeUserRole:p.b.storeUserRole,authenticateUatPersona:p.b.authenticateUatPersona,
    setError:x=>errors.push(x),navigate:x=>nav.push(x),getToken:p.a.getToken,getSessionRevision:p.a.getSessionRevision,getPurchaseIntent:()=>null,
    clearPurchaseIntent:()=>{},window:{open:()=>assert.fail("no external open")},
  });
  return {run:()=>h({preventDefault(){}}),errors,nav,busy,mounted,loginInFlight};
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

// A failed token-alias mutation must not turn old or partial storage into
// a new authenticated lifetime. Exercise each alias and both mutation paths.
for (const operation of ["storeToken", "logout"]) {
  for (const failedKey of ["access_token", "kiarolabs_token", "token"]) {
    const p = await load(patched); seed(p);
    const old = p.a.getToken(), revision = p.a.getSessionRevision();
    assert.equal(await p.b.verifyAdminSession(old, async () => identity("admin")), true);
    const oldAdmin = p.b.bindVerifiedAdminSession(old, revision);
    const oldLearner = p.a.bindUatSession(old, revision);
    const seen = [], removed = [];
    p.a.subscribeSessionRevision(() => seen.push([p.a.getSessionRevision(), p.a.getToken()]));
    const remove = p.storage.removeItem, write = p.storage.setItem;
    p.storage.removeItem = key => {
      removed.push(key);
      // Cleanup itself can also fail; the bearer may remain physically stored.
      if (key === failedKey) throw Error("synthetic blocked remove");
      return remove(key);
    };
    if (operation === "storeToken") {
      p.storage.setItem = (key, value) => {
        if (key === failedKey) throw Error("synthetic blocked write");
        return write(key, value);
      };
    }
    assert.throws(() => p.a[operation](bearer), /synthetic blocked (remove|write)/);
    assert.deepEqual(seen, [[revision + 1, null]]);
    assert.ok(removed.includes("access_token") && removed.includes("kiarolabs_token") &&
      removed.includes("token") && removed.includes("kiarolabs_user_email") &&
      removed.includes("kiarolabs_user_role"));
    assert.notEqual(p.storage.getItem(failedKey), null);
    assert.equal(p.a.getToken(), null);
    assert.equal(p.a.isAuthenticated(), false);
    assert.equal(p.b.isAdmin(), false);
    assert.equal(oldAdmin.isCurrent(), false);
    assert.equal(oldLearner.isCurrent(), false);
    for (const candidate of [old, bearer]) {
      assert.equal(await p.b.verifyAdminSession(candidate, async () => assert.fail("no identity request")), false);
    }
    // A cross-tab write/clear cannot promote a quarantined storage lifetime.
    p.dispatchStorage("access_token", old);
    p.dispatchStorage(null, null);
    p.dispatchStorage("token", bearer);
    assert.equal(p.a.getToken(), null);
    assert.equal(await p.b.verifyAdminSession(bearer, async () => assert.fail("no identity request")), false);
    repair++;
    // Repair storage, authenticate a new verified student, and ensure the
    // previous admin/learner guards stay revoked even if the token is reused.
    p.storage.removeItem = remove; p.storage.setItem = write;
    const fresh = await p.b.authenticateUatPersona(email, "test-only", signin, async () => identity("student"));
    assert.equal(fresh.identity.role, "student");
    assert.equal(p.a.getToken(), bearer); assert.equal(p.b.isAdmin(), false);
    assert.equal(oldAdmin.isCurrent(), false); assert.equal(oldLearner.isCurrent(), false);
    p.a.logout(); assertCleared(p);
    p.dispatchStorage("access_token", old);
    assert.equal(p.a.getToken(), old); // Normal post-clean-logout cross-tab behavior.
    assert.equal(p.b.isAdmin(), false); repair++;
  }
}

// Failed store with successful cleanup still cannot be repromoted by events;
// a subsequent successful explicit store restores legacy compatibility.
{
  const p = await load(patched); seed(p);
  const write = p.storage.setItem;
  p.storage.setItem = (key, value) => {
    if (key === "kiarolabs_token") throw Error("synthetic blocked write");
    return write(key, value);
  };
  assert.throws(() => p.a.storeToken(bearer), /blocked write/);
  assertCleared(p);
  p.dispatchStorage("access_token", bearer); assert.equal(p.a.getToken(), null);
  p.storage.setItem = write; p.a.storeToken(bearer);
  assert.equal(p.a.getToken(), bearer); assert.equal(p.b.isAdmin(), false);
  repair++;
}

// A contradiction in an already verified identity must revoke even when
// physical removal fails; a fresh /me may not authorize the leftover bearer.
{
  const p = await load(patched); seed(p);
  const token = p.a.getToken();
  assert.equal(await p.b.verifyAdminSession(token, async () => identity("admin")), true);
  p.storage.removeItem = () => { throw Error("synthetic blocked remove"); };
  assert.equal(await p.b.verifyUatSessionIdentity(token, async () => identity("student")), null);
  assert.equal(p.a.getToken(), null); assert.equal(p.b.isAdmin(), false);
  assert.equal(await p.b.verifyAdminSession(token, async () => assert.fail("no identity request")), false);
  repair++;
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
// The shared authenticated transport must reject a stale explicit bearer even
// if a caller misses its view guard. Exercise real staged auth storage, the
// synthetic future-origin gate, and replacement/logged-out/quarantined states.
for(const role of ["student","teacher","admin"]){
  for(const mode of ["replacement","logout","quarantined"]){
    const events=[];
    const p=await load(future,origin,async(target,o)=>{
      events.push([target,new Headers(o.headers).get("Authorization")]);
      return {ok:true,json:async()=>({ok:true})};
    });
    seed(p);
    const old=p.a.getToken(),rev=p.a.getSessionRevision();
    assert.equal(await p.b.verifyAdminSession(old,async()=>identity("admin")),true);
    const oldGuard=p.b.bindVerifiedAdminSession(old,rev);
    if(mode==="replacement"){
      p.a.storeToken("replacement-synthetic-token");
      const fresh=await p.b.verifyUatSessionIdentity(p.a.getToken(),async()=>identity(role));
      assert.equal(fresh.role,role);
    }else if(mode==="logout")p.a.logout();
    else{
      p.storage.removeItem=()=>{throw Error("synthetic blocked storage");};
      assert.throws(()=>p.a.logout(),/blocked storage/);
    }
    assert.equal(oldGuard.isCurrent(),false);
    for(const headers of [{Authorization:"Bearer "+old},new Headers({authorization:"Bearer "+old})]){
      await assert.rejects(()=>p.api.apiFetch(origin+"/practice/spelling/submit",{
        method:"POST",body:"{}",redirectOnMissingAuth:false,headers
      }),/UAT request session changed/);
      assert.equal(events.length,0);
    }
    if(mode==="replacement"){
      await p.api.apiFetch(origin+"/practice/spelling/courses",{
        headers:{Authorization:"Bearer replacement-synthetic-token"}
      });
      assert.deepEqual(events,[[origin+"/practice/spelling/courses","Bearer replacement-synthetic-token"]]);
    }else assert.equal(p.a.getToken(),null);
    repair++;
  }
}

function extractHandler(source,name){
  const marker=new RegExp("^([ ]*)const "+name+" = ","m").exec(source);
  assert.ok(marker,name);
  const start=marker.index+marker[0].length;
  const end=source.indexOf("\n"+marker[1]+"};",start);
  assert.ok(end>start,name);
  return stripTypeScriptTypes("("+source.slice(start,end+marker[1].length+2)+")");
}
function managerContext(p,call,session){
  const messages=[],statuses=[],refreshes=[],downloads=[],lessonStates=[];
  const guard=p.b.bindVerifiedAdminSession?.(session.token,session.revision);
  const context={API_BASE:"https://synthetic.example.invalid",apiFetch:call,guard,
    lessonName:"Synthetic Lesson",displayName:"",description:"",difficulty:"Core",courseName:"Synthetic Course",
    selected:{lesson_id:123,lesson_name:"Synthetic Lesson"},newLessonName:"Synthetic Renamed",newDisplayName:"",
    file:new Blob(["synthetic only"]),FormData,Blob,
    setLessons:x=>lessonStates.push(x),setCreating:()=>{},setStatus:x=>statuses.push(x),setLessonName:()=>{},setDisplayName:()=>{},setDescription:()=>{},setFile:()=>{},
    setUploading:()=>{},setExporting:()=>{},setRenaming:()=>{},setRenameOpen:()=>{},setDeleting:()=>{},setDeleteOpen:()=>{},setSelectedId:()=>{},
    onRefresh:()=>refreshes.push(true),
    toast:{success:x=>messages.push(["success",x]),error:x=>messages.push(["error",x])},
    URL:{createObjectURL:()=>{downloads.push("url");return "blob:synthetic";},revokeObjectURL:()=>{}},
    document:{createElement:()=>({click:()=>downloads.push("click")})},
  };
  return {context,messages,statuses,refreshes,downloads,lessonStates,guard};
}
async function verifiedAdmin(p){
  seed(p);assert.equal(await p.b.verifyAdminSession("old-synthetic-token",async()=>identity("admin")),true);
  return {token:p.a.getToken(),revision:p.a.getSessionRevision()};
}

// Reusable exact-session guard cannot be reused by an unverified or replacement principal.
{
  const p=await load(patched);seed(p);
  const guard=p.b.bindVerifiedAdminSession(p.a.getToken(),p.a.getSessionRevision());
  assert.equal(guard.isCurrent(),false);assert.throws(guard.assertCurrent,/session changed/);
  assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("student")),false);
  assert.equal(guard.isCurrent(),false);
  assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("admin")),false);
  assertCleared(p);assert.equal(guard.isCurrent(),false);
  p.a.storeToken("old-synthetic-token");
  assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("admin")),true);
  assert.equal(guard.isCurrent(),false);assert.throws(guard.assertCurrent,/session changed/);
  const renewed=p.b.bindVerifiedAdminSession(p.a.getToken(),p.a.getSessionRevision());
  assert.equal(renewed.isCurrent(),true);
  p.a.storeToken("old-synthetic-token");
  assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("admin")),true);
  assert.equal(renewed.isCurrent(),false);assert.throws(renewed.assertCurrent,/session changed/);
  repair++;
}

for(const path of managerPaths){
  const name=path.split("/").at(-1).replace(".tsx","");
  const subject=name.includes("Maths")?"maths":"nvr";
  const prefix="https://synthetic.example.invalid/admin/curriculum/"+subject;
  const source=patched[path];
  assert.ok(source.includes("useSyncExternalStore(subscribeSessionRevision, getSessionRevision, getSessionRevision)"));
  assert.ok(source.includes("<"+name+"Session key={revision} {...props} />"));
  assert.ok(source.indexOf("if (!token || verified?.token !== token || verified?.revision !== revision) return null;")<source.indexOf("return <"+name+"Content {...props} guard={guard} />"));
  assert.ok(source.includes("if (!guard.isCurrent()) return null;"));
  assert.ok(!source.includes("if (!embedded) {"),"embedded does not bypass identity check");

  // Execute the previous exact manager handler against the staged auth module.
  // A session change during create used to upload the file with the new token.
  {
    const p=await load(patched),session=await verifiedAdmin(p),d=deferred(),calls=[];
    const env=managerContext(p,async(target,opts)=>{
      calls.push({target,token:p.a.getToken(),method:opts?.method});
      return calls.length===1?{ok:true,json:()=>d.promise}:{ok:true,json:async()=>({data:{questions_upserted:1}})};
    },session);
    const active=vm.runInNewContext(extractHandler(original[path],"handleCreate"),env.context)();
    await tick();p.a.storeToken("replacement-synthetic-token");d.resolve({data:{lesson_id:123}});await active;
    assert.equal(calls.length,2);assert.equal(calls[1].target,prefix+"/upload-csv");
    assert.equal(calls[1].token,"replacement-synthetic-token");assert.equal(env.refreshes.length,1);baseline++;
  }

  // /me is required for the two manager components even when embedded.
  // Exact effect execution, not a browser or React render test.
  for(const role of ["student","teacher","admin","owner",null]){
    const p=await load(patched);seed(p);let calls=0;
    const g=mountGuard(patched,path,p,async()=>{calls++;if(!role)throw Error("synthetic outage");return identity(role);});
    assert.equal(g.states[0],null);await tick();assert.equal(calls,1);
    if(role==="admin"){
      assert.equal(g.states.at(-1).token,"old-synthetic-token");assert.equal(g.nav.length,0);
    }else{
      assert.equal(g.states.at(-1),null);assert.deepEqual(g.nav,["/"]);assert.equal(p.b.isAdmin(),false);
    }repair++;
  }
  {
    const p=await load(patched);const g=mountGuard(patched,path,p,async()=>assert.fail("no /me without token"));
    await tick();assert.equal(g.states.at(-1),null);assert.deepEqual(g.nav,["/login"]);repair++;
  }
  {
    const p=await load(patched);seed(p);const d=deferred();
    const g=mountGuard(patched,path,p,()=>d.promise);
    p.dispatchStorage("access_token","replacement-synthetic-token");
    p.dispatchStorage("access_token","old-synthetic-token");d.resolve(identity("admin"));await tick();
    assert.equal(g.states.at(-1),null);assert.equal(p.b.isAdmin(),false);repair++;
  }

  // Already queued handlers cannot start any operation with a replacement session.
  for(const handlerName of ["handleCreate","handleRename","handleDelete","handleUpload","downloadCsv","downloadTemplate","loadLessons"]){
    const p=await load(patched),session=await verifiedAdmin(p);
    const env=managerContext(p,async()=>assert.fail("old handler must not request"),session);
    p.a.storeToken("replacement-synthetic-token");
    assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("admin")),true);
    await vm.runInNewContext(extractHandler(source,handlerName),env.context)(env.guard);
    await tick();assert.deepEqual(env.messages,[]);assert.deepEqual(env.refreshes,[]);assert.deepEqual(env.downloads,[]);assert.deepEqual(env.lessonStates,[]);repair++;
  }

  // The actual two-stage create handlers must not transfer a pending operation.
  for(const mode of ["replacement-admin","cross-tab-ABA","logout","second-response","unchanged"]){
    const p=await load(patched),session=await verifiedAdmin(p),d=deferred(),calls=[];
    const response={data:{lesson_id:123,display_name:"Synthetic Lesson",questions_upserted:1}};
    const env=managerContext(p,async(target,opts)=>{
      calls.push({target,token:p.a.getToken(),method:opts?.method,lesson:opts?.body instanceof FormData?opts.body.get("lesson_id"):null});
      const wait=mode==="second-response"?calls.length===2:calls.length===1;
      return {ok:true,json:()=>wait?d.promise:Promise.resolve(response)};
    },session);
    const active=vm.runInNewContext(extractHandler(source,"handleCreate"),env.context)();
    await tick();
    assert.equal(calls.length,mode==="second-response"?2:1);
    if(mode==="replacement-admin"){
      p.a.storeToken("replacement-synthetic-token");
      assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("admin")),true);
    }else if(mode==="cross-tab-ABA"){
      p.dispatchStorage("access_token","replacement-synthetic-token");
      p.dispatchStorage("access_token","old-synthetic-token");
      assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("admin")),true);
    }else if(mode==="logout"||mode==="second-response")p.a.logout();
    d.resolve(response);await active;
    assert.equal(calls[0].target,prefix+"/lessons");assert.equal(calls[0].method,"POST");
    if(mode==="unchanged"||mode==="second-response"){
      assert.equal(calls.length,2);assert.equal(calls[1].target,prefix+"/upload-csv");
      assert.equal(calls[1].method,"POST");assert.equal(calls[1].token,session.token);
      if(subject==="nvr")assert.equal(calls[1].lesson,"123");
    }else assert.equal(calls.length,1);
    if(mode==="unchanged"){
      assert.equal(env.messages[0][0],"success");assert.equal(env.refreshes.length,1);
    }else{
      assert.deepEqual(env.messages,[]);assert.deepEqual(env.refreshes,[]);assert.equal(env.statuses.at(-1),null);
    }repair++;
  }

  // All other action handlers must discard delayed results after session change.
  for(const handlerName of ["handleRename","handleDelete","handleUpload","downloadCsv","downloadTemplate","loadLessons"]){
    const p=await load(patched),session=await verifiedAdmin(p),d=deferred(),calls=[];
    const env=managerContext(p,async(target,opts)=>{
      calls.push({target,method:opts?.method});
      if(handlerName==="handleDelete")return d.promise;
      return {ok:true,json:()=>d.promise,blob:()=>d.promise};
    },session);
    const active=vm.runInNewContext(extractHandler(source,handlerName),env.context)(env.guard);
    await tick();assert.equal(calls.length,1);assert.ok(calls[0].target.startsWith(prefix+"/"));
    p.a.logout();
    d.resolve(handlerName==="handleDelete"?{ok:true}:handlerName.startsWith("download")?new Blob(["synthetic"]):{data:[]});
    await active;await tick();assert.deepEqual(env.messages,[]);assert.deepEqual(env.refreshes,[]);assert.deepEqual(env.downloads,[]);assert.deepEqual(env.lessonStates,[]);repair++;
  }

  // Valid same-session export/read still work. No real downloads or requests.
  for(const handlerName of ["downloadCsv","downloadTemplate","loadLessons"]){
    const p=await load(patched),session=await verifiedAdmin(p);
    const env=managerContext(p,async()=>({ok:true,json:async()=>({data:[{lesson_id:123}]}),blob:async()=>new Blob(["synthetic"])}),session);
    await vm.runInNewContext(extractHandler(source,handlerName),env.context)(env.guard);await tick();
    if(handlerName==="loadLessons")assert.equal(env.lessonStates.length,1);
    else assert.deepEqual(env.downloads,["url","click"]);
    repair++;
  }
}
const learnerPaths=["src/pages/SpellingSprintSession.tsx","src/pages/WordSprintSession.tsx","src/components/practice/MicroChallengeFlow.tsx","src/components/practice/WordSprintMicroChallenge.tsx","src/components/practice/WordSprintCurriculumRail.tsx"];
function extractLearner(source,name){
  const marker=new RegExp("^([ ]*)async function "+name+"\\(","m").exec(source);
  assert.ok(marker,name);
  const start=marker.index+marker[1].length,end=source.indexOf("\n"+marker[1]+"}\n",start);
  assert.ok(end>start,name);
  return stripTypeScriptTypes("("+source.slice(start,end+marker[1].length+2)+")");
}
function learnerContext(p,request,session,old=false){
  const events=[];
  const record=key=>value=>events.push([key,typeof value==="function"?"state-update":value]);
  const roleGuard=p.a.bindUatSession?.(session.token,session.revision);
  const c={API_BASE:p.api.API_BASE,apiFetch:request,fetch:request,session:roleGuard,
    getToken:p.a.getToken,headers:{...(old?{Authorization:"Bearer "+session.token}:{}),"Content-Type":"application/json",Accept:"application/json"},
    question:{word_id:7,word:"synthetic",lesson_id:11,question_id:"synthetic-question",session_id:"synthetic-session",selection_mode:"single"},currentQuestion:{word_id:7,word:"synthetic"},answer:"synthetic",selectedOptions:["synthetic"],selectedOption:"synthetic",
    loading:false,submitting:false,wordId:"7",activeLessonId:"11",lessonName:"Synthetic Lesson",activeLessonName:"Synthetic Lesson",answers:[{word_id:7,answer:"synthetic",correct:true}],questionStartedAtRef:{current:0},startTimeRef:{current:0},completionRequested:{current:false},initialLessonId:"11",cancelled:false,
    cleanText:x=>String(x??""),sanitizeCurriculumLabel:x=>x,normalizeSessionPayload:x=>({question:x,access:"full",previewLocked:false}),handleSelectLesson:(...x)=>events.push(["SelectLesson",x]),sanitizeExampleSentence:x=>String(x??""),console:{error:()=>{}},
  };
  for(const key of ["Feedback","Answers","TotalAnswered","Score","Result","Error","Loading","Submitting","PreviewLocked","AccessMode","IsCorrect","IsPartiallyCorrect","IsFullyCorrect","CorrectAnswer","CorrectAnswers","FeedbackHint","FeedbackExplanation","Submitted","Question","QuestionNumber","LessonQuestionCount","Answer","ShowHint","HintReady","Questions","CurrentIndex","SelectedOption","SelectedOptions","Finished","ActiveLessonId","LessonName","CourseName","CompletionUnavailable","Completing"])c["set"+key]=record(key);
  return {c,events};
}

// Learner session guard denies logged-out, re-issued and cross-tab ABA sessions.
{
  const p=await load(patched);const anonymous=p.a.bindUatSession(null,p.a.getSessionRevision());
  assert.equal(anonymous.isCurrent(),false);assert.throws(anonymous.assertCurrent,/session changed/);
  seed(p);const guard=p.a.bindUatSession(p.a.getToken(),p.a.getSessionRevision());
  assert.equal(guard.isCurrent(),true);
  p.dispatchStorage("access_token","replacement-synthetic-token");
  p.dispatchStorage("access_token","old-synthetic-token");
  assert.equal(guard.isCurrent(),false);assert.throws(guard.assertCurrent,/session changed/);
  repair++;
}

for(const path of learnerPaths){
  const name=path.split("/").at(-1).replace(".tsx",""),source=patched[path];
  assert.ok(!/\bfetch\(/.test(source),"no raw fetch in reviewed source");
  assert.ok(!source.includes("Authorization:"),"no caller-built bearer");
  assert.ok(source.includes("const [session] = useState(() => bindUatSession(getToken(), getSessionRevision()))"));
  assert.ok(source.includes("useSyncExternalStore(subscribeSessionRevision, getSessionRevision, getSessionRevision)"));
  const qualifier=path.includes("MicroChallenge")?' + ":" + props.wordId':name==="WordSprintCurriculumRail"?' + ":" + props.module':"";
  assert.ok(source.includes("<"+name+"Content key={revision"+qualifier+"}"));
  repair++;
}

// Exact original write handlers sent old work with replacement credentials and
// bypassed the already-disconnected shared API module (mock fetch only).
for(const [path,name] of [[learnerPaths[0],"handleSubmit"],[learnerPaths[2],"submitMicroChallengeResult"],[learnerPaths[3],"finishChallenge"]]){
  const p=await load(patched);seed(p);const session={token:p.a.getToken(),revision:p.a.getSessionRevision()},calls=[];
  const env=learnerContext(p,async(target,opts)=>{
    calls.push({target,token:opts.headers.Authorization,method:opts.method});return {ok:true,json:async()=>({correct:true})};
  },session,true);
  p.a.storeToken("replacement-synthetic-token");
  await vm.runInNewContext(extractLearner(original[path],name),env.c)();
  assert.equal(calls.length,1);assert.equal(calls[0].token,"Bearer replacement-synthetic-token");
  assert.ok(calls[0].target.startsWith("https://uat-api-not-configured.invalid/"));baseline++;
}

const entries=[
  [learnerPaths[0],"bootstrapLesson","read"],
  [learnerPaths[0],"handleSelectLesson","read"],
  [learnerPaths[0],"loadNextQuestion","read"],
  [learnerPaths[0],"handleSubmit","grade"],
  [learnerPaths[1],"startSession","read"],
  [learnerPaths[1],"nextQuestion","read"],
  [learnerPaths[1],"submitAnswer","grade"],
  [learnerPaths[2],"loadMicroChallenge","read"],
  [learnerPaths[2],"handleSubmit","grade"],
  [learnerPaths[2],"submitMicroChallengeResult","complete"],
  [learnerPaths[3],"loadChallenge","read"],
  [learnerPaths[3],"handleSubmit","grade"],
  [learnerPaths[3],"finishChallenge","complete"],
];
const deliveredKeys=new Set(["Feedback","Answers","TotalAnswered","Score","Result","Question","Questions","SelectLesson"]);
const delivered=events=>events.filter(([key,value])=>deliveredKeys.has(key)&&value!==null&&!(Array.isArray(value)&&value.length===0)&&value!==0);
const parameters=name=>name==="handleSelectLesson"?["11","Synthetic Lesson","Synthetic Course"]:name==="startSession"?["11"]:[];
for(const [path,name,kind] of entries){
  const expr=extractLearner(patched[path],name);
  // A queued old closure must never reach actual request after replacement.
  {
    const p=await load(patched);seed(p);const session={token:p.a.getToken(),revision:p.a.getSessionRevision()};
    const env=learnerContext(p,()=>assert.fail("old learner request"),session);
    p.a.storeToken("replacement-synthetic-token");
    await vm.runInNewContext(expr,env.c)(...parameters(name));
    assert.deepEqual(delivered(env.events),[]);repair++;
  }
  // Existing shared API remains fail-closed when origin is not approved.
  {
    const p=await load(patched);seed(p);const session={token:p.a.getToken(),revision:p.a.getSessionRevision()};
    const env=learnerContext(p,p.api.apiFetch,session);
    env.c.fetch=()=>assert.fail("raw fetch must not bypass intake");
    await vm.runInNewContext(expr,env.c)(...parameters(name));
    assert.deepEqual(delivered(env.events),[]);repair++;
  }
  // Delayed body or completion response after a delivered cross-tab ABA
  // cannot update old grades/questions/results or auto-select another lesson.
  {
    const p=await load(patched);seed(p);const session={token:p.a.getToken(),revision:p.a.getSessionRevision()},d=deferred(),calls=[];
    const env=learnerContext(p,async(target,opts)=>{
      calls.push({target,method:opts?.method});
      assert.ok(!opts?.headers?.Authorization);
      return kind==="complete"?d.promise:{ok:true,json:()=>d.promise};
    },session);
    const active=vm.runInNewContext(expr,env.c)(...parameters(name));
    await tick();assert.equal(calls.length,1);
    // Reset recorded local pre-request loading/reset state.
    env.events.length=0;
    p.dispatchStorage("access_token","replacement-synthetic-token");
    p.dispatchStorage("access_token","old-synthetic-token");
    d.resolve(kind==="complete"?{ok:true}:{correct:true,fully_correct:true,word_id:7,lesson_item_count:3});
    await active;assert.deepEqual(delivered(env.events),[]);repair++;
  }
  if(kind==="grade"||kind==="complete"){
    // HTTP errors cannot become accepted grades/completion receipts.
    const p=await load(patched);seed(p);const session={token:p.a.getToken(),revision:p.a.getSessionRevision()},calls=[];
    const env=learnerContext(p,async(target,opts)=>{calls.push({target,method:opts?.method});return {ok:false,status:503,json:async()=>({correct:true})};},session);
    const run=vm.runInNewContext(expr,env.c);
    await run(...parameters(name));assert.equal(calls.length,1);assert.deepEqual(delivered(env.events),[]);
    if(kind==="complete"){
      assert.ok(env.events.some(([key,val])=>key==="CompletionUnavailable"&&val===true));
      await run(...parameters(name));assert.equal(calls.length,1,"no ambiguous completion retry");
    }repair++;
  }
  if(kind==="grade"||kind==="complete"){
    // Successful mocked same-session requests preserve the original endpoint/payload path.
    const p=await load(patched);seed(p);const session={token:p.a.getToken(),revision:p.a.getSessionRevision()},calls=[];
    const env=learnerContext(p,async(target,opts)=>{calls.push({target,method:opts?.method,body:JSON.parse(opts.body)});return {ok:true,status:200,json:async()=>({correct:true,fully_correct:true,correct_word:"synthetic",correct_answer:"synthetic"})};},session);
    const run=vm.runInNewContext(expr,env.c);await run(...parameters(name));
    assert.equal(calls.length,1);assert.equal(calls[0].method,"POST");
    assert.ok(delivered(env.events).some(([key])=>key===(kind==="complete"?"Result":path===learnerPaths[1]?"Answers":"Feedback")));
    if(kind==="complete"){await run(...parameters(name));assert.equal(calls.length,1,"one completion request per loaded challenge");}
    repair++;
  }
}

// Rail auto-selection is subject-specific and cannot run from a stale result.
for(const module of ["words","spelling"]){
  const source=patched[learnerPaths[4]],begin=source.indexOf("  useEffect(() => {\n    if (!session.isCurrent())"),end=source.indexOf("  }, [token, module]);",begin)+"  }, [token, module]);".length;
  assert.ok(begin>=0&&end>begin);
  for(const mode of ["unchanged","replacement","disabled","cancelled"]){
    const p=await load(patched);seed(p);const token=p.a.getToken(),session=p.a.bindUatSession(token,p.a.getSessionRevision()),d=deferred(),calls=[],selections=[];
    const apiFetch=mode==="disabled"?p.api.apiFetch:async(target,options)=>{calls.push(target);assert.ok(!options.headers.Authorization);return {ok:true,json:()=>d.promise};};
    const noop=()=>{};let cleanup;
    vm.runInNewContext(stripTypeScriptTypes(source.slice(begin,end)),{session,module,token,API_BASE:p.api.API_BASE,apiFetch,
      setLoading:noop,setError:noop,setInitialised:noop,setCourses:noop,setExpandedCourses:noop,
      activeLessonId:null,onSelectLesson:(...args)=>selections.push(args),formatCurriculumLabel:x=>x,sanitizeLabels:false,
      useEffect:fn=>{cleanup=fn();}});
    await tick();
    if(mode==="replacement")p.a.storeToken("replacement-synthetic-token");
    if(mode==="cancelled"){assert.equal(typeof cleanup,"function");cleanup();}
    d.resolve([{course_id:1,course_name:"Synthetic Course",lessons:[{lesson_id:11,lesson_name:"Synthetic Lesson",lesson_order:1}]}]);await tick();
    if(mode==="disabled")assert.deepEqual(calls,[]);
    else assert.deepEqual(calls,[p.api.API_BASE+(module==="words"?"/practice/courses":"/practice/spelling/courses")]);
    if(mode==="unchanged")assert.deepEqual(selections,[["11","Synthetic Lesson","Synthetic Course"]]);
    else assert.deepEqual(selections,[]);
    repair++;
  }
}
// Math/NVR practice: execute the exact original/patched submission body,
// mocked only at the API boundary. Check append-only POST bodies and outcomes.
const practicePath="src/pages/PracticeSession.tsx";
function practiceEnv(p,subject,request,preview=false){
  const events=[],question={id:"synthetic-question",_questionId:17,courseName:"Synthetic topic",text:"Synthetic stem",options:["a","b"],correctIndex:0};
  const guard=p.a.bindUatSession(p.a.getToken(),p.a.getSessionRevision());
  const c={API_BASE:p.api.API_BASE,apiFetch:request,fetch:request,getToken:p.a.getToken,
    isLiveCurrent:guard.isCurrent,isMathSprint:subject==="math",isNVRSprint:subject==="nvr",
    useNVRLiveFlow:subject==="nvr"&&!preview,usePreviewMockFlow:preview,hasFullAccess:!preview,
    selectedLessonId:"11",currentQuestion:question,activeQuestion:question,selectedOption:0,
    currentIndex:0,mockQuestions:[question],loading:false,submitted:false,
    loadedQuestion:{current:question},submissionPending:{current:false},submissionInFlight:{current:false},questionRequest:{current:0},
    isTimedExamLesson:false,timedExamActive:false,timedExamFinished:false,console:{error:()=>{}},
  };
  for(const key of ["Loading","Error","Submitted","Answers","Score","CurrentQuestion","TimedExamActive","ExamStartTime","SelectedLessonQuestionCount","QuestionNumber","SelectedOption","SelectedLessonId","SelectedLessonName"])c["set"+key]=value=>events.push([key,value]);
  return {c,events};
}
const grades=e=>e.filter(([k,v])=>k==="Answers"||k==="Score"||k==="Submitted"&&v===true);
for(const subject of ["math","nvr"]){
  const expectedBody={lesson_id:11,question_id:17,selected_option:"A",...(subject==="nvr"?{correct_option:"A"}:{})};
  {
    const p=await load(patched);seed(p);const calls=[];
    const e=practiceEnv(p,subject,async(target,o)=>{calls.push([target,o.headers.Authorization]);return {ok:false,status:503,json:async()=>({correct:true})};});
    p.a.storeToken("replacement-synthetic-token");
    await vm.runInNewContext(extractLearner(original[practicePath],"handleSubmit"),e.c)();
    assert.deepEqual(calls,[[p.api.API_BASE+"/practice/"+subject+"/submit","Bearer replacement-synthetic-token"]]);
    assert.ok(grades(e.events).length>=2,"original reports grade on failed HTTP");baseline++;
  }
  for(const mode of ["success","http-error","network-error","disabled","replacement","aba","old-question","double-click","unmounted","no-entitlement"]){
    const p=await load(patched);seed(p);const calls=[],d=deferred();
    const e=practiceEnv(p,subject,mode==="disabled"?p.api.apiFetch:async(target,o)=>{
      calls.push({target,method:o.method,body:JSON.parse(o.body)});
      assert.ok(!o.headers.Authorization);
      if(mode==="network-error")throw Error("synthetic outage");
      if(mode==="aba")return subject==="nvr"?d.promise:{ok:true,json:()=>d.promise};
      if(mode==="double-click")return d.promise;
      return {ok:mode!=="http-error",status:mode==="http-error"?503:200,json:async()=>({correct:true,correct_answer:"A"})};
    });
    e.c.fetch=()=>assert.fail("raw fetch bypass");
    if(mode==="replacement")p.a.storeToken("replacement-synthetic-token");
    if(mode==="old-question")e.c.loadedQuestion.current={id:"another-question"};
    if(mode==="unmounted")e.c.isLiveCurrent=()=>false;
    if(mode==="no-entitlement")e.c.hasFullAccess=false;
    const run=vm.runInNewContext(extractLearner(patched[practicePath],"handleSubmit"),e.c);
    const first=run();
    if(mode==="aba"||mode==="double-click"){
      await tick();assert.equal(calls.length,1);
      if(mode==="double-click")await run();
      else {p.dispatchStorage("access_token","replacement-synthetic-token");p.dispatchStorage("access_token","old-synthetic-token");}
      d.resolve(subject==="nvr"||mode==="double-click"?{ok:true,json:async()=>({correct:true,correct_answer:"A"})}:{correct:true,correct_answer:"A"});
    }
    await first;await run();
    const called=!["disabled","replacement","old-question","unmounted","no-entitlement"].includes(mode);
    assert.deepEqual(calls,called?[{target:p.api.API_BASE+"/practice/"+subject+"/submit",method:"POST",body:expectedBody}]:[]);
    if(["success","double-click"].includes(mode))assert.equal(grades(e.events).length,3);
    else assert.equal(grades(e.events).length,0);
    repair++;
  }
  {
    const p=await load(patched),e=practiceEnv(p,subject,()=>assert.fail("preview must remain local"),true);
    await vm.runInNewContext(extractLearner(patched[practicePath],"handleSubmit"),e.c)();
    assert.equal(grades(e.events).length,3);repair++;
  }
  // Exact loader callback: stale responses, HTTP errors and competing reads.
  const source=patched[practicePath],name=subject==="math"?"Math":"NVR";
  const begin=source.indexOf("useCallback(async (lessonId: string) => {",source.indexOf("const fetchNext"+name+"Question"));
  const end=source.indexOf("}, [isLiveCurrent]);",begin);
  assert.ok(begin>=0&&end>begin);
  const expr=stripTypeScriptTypes("("+source.slice(begin+"useCallback(".length,end+1)+")");
  for(const mode of ["success","disabled","replacement","aba","race","http-error"]){
    const p=await load(patched);seed(p);const d=deferred(),calls=[];
    const sample={question_id:17,stem:"Synthetic",options:["a","b"],option_a:"a",option_b:"b",correct_option:"A"};
    const e=practiceEnv(p,subject,mode==="disabled"?p.api.apiFetch:async(target,o)=>{
      calls.push(target);assert.ok(!o?.headers?.Authorization);
      return {ok:mode!=="http-error",status:503,json:()=>mode==="aba"||mode==="race"&&calls.length===1?d.promise:Promise.resolve({...sample,question_id:calls.length===2?18:17})};
    });
    if(mode==="replacement")p.a.logout();
    const run=vm.runInNewContext(expr,e.c);const first=run("11");
    if(mode==="aba"){await tick();p.dispatchStorage("access_token","alternate");p.dispatchStorage("access_token","old-synthetic-token");d.resolve(sample);}
    if(mode==="race"){await tick();await run("12");d.resolve(sample);}
    await first;
    const questions=e.events.filter(([key,v])=>key==="CurrentQuestion"&&v);
    assert.equal(questions.length,["success","race"].includes(mode)?1:0);
    if(mode==="race")assert.equal(questions[0][1].id,"18");
    if(mode==="success")assert.equal(calls[0],p.api.API_BASE+"/practice/"+subject+"/question?lesson_id=11");
    repair++;
  }
}

// Execute the actual hook module with a minimal state/effect runner. It must
// mask old data synchronously before effects and suppress old fallback reads.
const dashboardPath="src/hooks/useDashboardData.ts";
async function dashboardHarness(src,p,request){
  let states=[],index=0,effects=[],depsBySlot=[],cleanups=[];
  const react={
    useSyncExternalStore:(_subscribe,snapshot)=>snapshot(),
    useState(initial){const i=index++;if(!(i in states))states[i]=typeof initial==="function"?initial():initial;return [states[i],v=>{states[i]=typeof v==="function"?v(states[i]):v;}];},
    useEffect(fn,deps){const i=index++;if(!depsBySlot[i]||deps.some((v,j)=>v!==depsBySlot[i][j])){depsBySlot[i]=deps;effects.push(()=>{cleanups[i]?.();cleanups[i]=fn();});}},
  };
  const ctx=vm.createContext({console:{error:()=>{},log:()=>{}},fetch:request});
  const mod=new vm.SourceTextModule(stripTypeScriptTypes(src[dashboardPath]),{context:ctx,initializeImportMeta(meta){meta.env={DEV:false};}});
  const namespaces={"react":react,"@/lib/api":{API_BASE:p.api.API_BASE,apiFetch:request},"@/lib/auth":p.a,"@/lib/access":p.b};
  await mod.link(name=>{
    const ns=namespaces[name];assert.ok(ns,name);
    return new vm.SyntheticModule(Object.keys(ns),function(){for(const key of Object.keys(ns))this.setExport(key,ns[key]);},{context:ctx});
  });await mod.evaluate();
  return {render(){index=0;return mod.namespace.useDashboardData();},flush(){const list=effects;effects=[];list.forEach(f=>f());},unmount(){for(const f of cleanups)f?.();}};
}
const primary={modules:{maths:{unlocked:true,attempts:2,accuracy:75},nvr:{unlocked:false,attempts:0}},insights:{strongest:"maths",weakest:"nvr"}};
{
  const p=await load(patched);seed(p);
  const h=await dashboardHarness(original,p,async()=>({ok:true,json:async()=>primary}));
  h.render();h.flush();await tick();assert.equal(h.render().getAccess("mathsprint"),"full");
  p.a.storeToken("alternate");
  assert.equal(h.render().getAccess("mathsprint"),"full","original retains old learner entitlement");baseline++;
}
for(const mode of ["success","disabled","replacement-before-body","replacement-after-data","aba-fallback","cancelled","anonymous"]){
  const p=await load(patched);if(mode!=="anonymous")seed(p);
  const d=deferred(),calls=[];
  const h=await dashboardHarness(patched,p,mode==="disabled"?p.api.apiFetch:async(target,o)=>{
    calls.push(target);assert.ok(!o?.headers?.Authorization);
    if(mode==="replacement-before-body"||mode==="cancelled")return {ok:true,json:()=>d.promise};
    if(mode==="aba-fallback")return target.endsWith("/practice/dashboard")?{ok:true,json:()=>d.promise}:{ok:true,json:async()=>({modules:{maths:{unlocked:true,attempts:0}}})};
    return {ok:true,json:async()=>primary};
  });
  const first=h.render();h.flush();await tick();
  if(mode==="replacement-after-data"){
    const old=h.render();assert.equal(old.getAccess("mathsprint"),"full");
    p.a.storeToken("alternate");
    assert.equal(old.getAccess("mathsprint"),"locked");
  }
  if(mode==="replacement-before-body")p.a.storeToken("alternate");
  if(mode==="aba-fallback"){assert.equal(calls.length,2);p.dispatchStorage("access_token","alternate");p.dispatchStorage("access_token","old-synthetic-token");}
  if(mode==="cancelled")h.unmount();
  d.resolve(primary);await tick();
  const result=h.render();
  if(mode==="success"){assert.equal(result.getAccess("mathsprint"),"full");assert.equal(result.getAccess("nvrsprint"),"locked");assert.equal(result.data.modules.maths.attempts,2);}
  else {assert.equal(result.getAccess("mathsprint"),"locked");assert.ok(!result.data?.modules.maths.unlocked);}
  if(mode==="anonymous"||mode==="disabled")assert.equal(calls.length,0);
  if(mode==="replacement-before-body")assert.equal(calls.length,1);
  repair++;
}

// Exact rail effect. Only the two reviewed subject routes may reach the API.
const mathRailPath="src/components/practice/MathSprintCurriculumRail.tsx";
{
  const source=patched[mathRailPath],begin=source.indexOf("  useEffect(() => {"),end=source.indexOf("  }, [session, resolvedEndpoint]);",begin)+"  }, [session, resolvedEndpoint]);".length;
  assert.ok(begin>=0&&end>begin);
  for(const subject of ["math","nvr"])for(const mode of ["success","disabled","replacement","cancelled","unsupported","retry"]){
    const p=await load(patched);seed(p);const session=p.a.bindUatSession(p.a.getToken(),p.a.getSessionRevision()),calls=[],selections=[],d=deferred(),errors=[];
    const base=mode==="retry"?"https://mock-uat.example.invalid":p.api.API_BASE;
    const resolvedEndpoint=base+"/practice/"+(mode==="unsupported"?"spelling":subject)+"/lessons";
    const apiFetch=mode==="disabled"?p.api.apiFetch:async(target,opts)=>{
      calls.push(target);assert.ok(!opts?.headers?.Authorization);assert.ok(opts.signal instanceof AbortSignal);
      if(mode==="retry"&&calls.length===1)return {ok:false,status:503};
      return {ok:true,json:()=>d.promise};
    };
    let cleanup;
    vm.runInNewContext(stripTypeScriptTypes(source.slice(begin,end)),{session,resolvedEndpoint,API_BASE:base,apiFetch,
      setLoading:()=>{},setError:e=>errors.push(e),setLessons:()=>{},activeLessonId:null,onSelectLesson:(...args)=>selections.push(args),
      useEffect:fn=>{cleanup=fn();},AbortController,AbortSignal,setTimeout:(fn,ms)=>{if(ms===2000)queueMicrotask(fn);return 1;},clearTimeout:()=>{}});
    await tick();
    if(mode==="replacement")p.a.storeToken("alternate");
    if(mode==="cancelled")cleanup();
    d.resolve([{lesson_id:11,lesson_name:"Synthetic lesson",question_count:1}]);await tick();
    if(["success","retry"].includes(mode))assert.deepEqual(selections,[["11","Synthetic lesson"]]);else assert.deepEqual(selections,[]);
    assert.deepEqual(calls,["disabled","unsupported"].includes(mode)?[]:Array(mode==="retry"?2:1).fill(resolvedEndpoint));
    cleanup();repair++;
  }
}
// A separate boundary oracle exercises the real shared API module (not a
// stub) and the original-vs-patched submission payload. An approved origin is
// inserted only into the in-memory test source; it is never deployed or saved.
const testOrigin="https://synthetic-uat.example.invalid";
const enabled={...patched,["src/lib/api.ts"]:patched["src/lib/api.ts"].replace("new Set<string>();",'new Set<string>(["'+testOrigin+'"]);')};
assert.notEqual(enabled["src/lib/api.ts"],patched["src/lib/api.ts"]);
for(const subject of ["math","nvr"]){
  const old=await load(patched);seed(old);
  const oldCalls=[],oe=practiceEnv(old,subject,async(target,o)=>{
    oldCalls.push({url:target.replace(old.api.API_BASE,testOrigin),method:o.method,body:JSON.parse(o.body)});
    return {ok:true,json:async()=>({correct:true,correct_answer:"A"})};
  });
  await vm.runInNewContext(extractLearner(original[practicePath],"handleSubmit"),oe.c)();
  assert.equal(oldCalls.length,1);
  for(const mode of ["success","replacement","aba","disabled","http-error"]){
    const d=deferred(),calls=[];
    const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(url,o)=>{
      const h=new Headers(o.headers);assert.equal(h.get("Authorization"),"Bearer old-synthetic-token");
      assert.equal(o.credentials,"omit");assert.equal(o.redirect,"error");
      calls.push({url,method:o.method,body:JSON.parse(o.body)});
      if(mode==="aba")return subject==="nvr"?d.promise:{ok:true,json:()=>d.promise};
      return {ok:mode!=="http-error",status:mode==="http-error"?503:200,json:async()=>({correct:true,correct_answer:"A"})};
    });
    seed(p);
    const e=practiceEnv(p,subject,p.api.apiFetch);e.c.fetch=()=>assert.fail("direct boundary bypass");
    if(mode==="replacement")p.a.storeToken("alternate");
    const run=vm.runInNewContext(extractLearner(patched[practicePath],"handleSubmit"),e.c);
    const active=run();
    if(mode==="aba"){await tick();p.dispatchStorage("access_token","alternate");p.dispatchStorage("access_token","old-synthetic-token");d.resolve(subject==="nvr"?{ok:true}:{correct:true,correct_answer:"A"});}
    await active;
    assert.deepEqual(calls,["replacement","disabled"].includes(mode)?[]:oldCalls);
    assert.equal(grades(e.events).length,mode==="success"?3:0);
    repair++;
  }
}

// Verify both exact bootstrap effects prevent stale or superseded lesson
// adoption, including re-issued sessions and an in-flight manual selection.
{
  const source=patched[practicePath];
  for(const subject of ["math","nvr"]){
    const marker=subject==="nvr"?"  // NVR auto-bootstrap":"  useEffect(() => {\n    if (!isLiveCurrent() || !hasFullAccess";
    const begin=source.indexOf("  useEffect(() => {",source.indexOf(marker));
    const end=source.indexOf(");",source.indexOf(subject==="nvr"?"fetchNextNVRQuestion, isLiveCurrent]);":"    isLiveCurrent,\n  ]);",begin))+2;
    assert.ok(begin>=0&&end>begin);
    for(const mode of ["success","replacement","cancelled","manual-selection","disabled"]){
      const p=await load(patched);seed(p);const d=deferred(),calls=[],adopted=[];
      const e=practiceEnv(p,subject,mode==="disabled"?p.api.apiFetch:async(target,o)=>{calls.push(target);assert.ok(!o?.headers?.Authorization);return {ok:true,json:()=>d.promise};});
      const c=e.c;c.selectedLessonId=null;c.currentQuestion=null;c.questionNumber=0;c.initialLessonId=null;
      c.fetchNextMathQuestion=c.fetchNextNVRQuestion=async(id)=>adopted.push(id);
      let cleanup;c.useEffect=f=>{cleanup=f();};
      vm.runInNewContext(stripTypeScriptTypes(source.slice(begin,end)),c);
      await tick();
      if(mode==="replacement")p.a.storeToken("alternate");
      if(mode==="cancelled")cleanup();
      if(mode==="manual-selection")c.questionRequest.current++;
      d.resolve([{lesson_id:11,lesson_name:"Synthetic lesson"}]);await tick();
      assert.deepEqual(adopted,mode==="success"?["11"]:[]);
      assert.deepEqual(calls,mode==="disabled"?[]:[p.api.API_BASE+"/practice/"+subject+"/lessons"]);
      repair++;
    }
  }
}
// Exact dashboard effect and role verification through the actual API boundary.
const dashboardPage="src/pages/Dashboard.tsx";
const dashboardReads=["/practice/resume","/dashboard/insights","/practice/engagement","/practice/progress/weekly-improvement"];
const stateKeys=["Resume","Insights","Engagement","Weekly"];
function dashboardPageEffect(src,p,{me=p.api.fetchMe,request=p.api.apiFetch,raw=()=>assert.fail("direct dashboard fetch bypass"),snapshot}={}){
  const source=src[dashboardPage],begin=source.indexOf("  useEffect(() => {"),end=source.indexOf(");",source.indexOf("  }, [navigate",begin))+2;
  assert.ok(begin>=0&&end>begin);
  const token=snapshot?snapshot.token:p.a.getToken(),revision=snapshot?snapshot.revision:p.a.getSessionRevision();
  const states=[],nav=[],mounted={current:false};
  const session=p.a.bindUatSession(token,revision);
  let cleanup;
  const c={token,revision,session,mounted,API_BASE:p.api.API_BASE,
    getToken:p.a.getToken,getSessionRevision:p.a.getSessionRevision,logout:p.a.logout,
    storeUserEmail:p.b.storeUserEmail,storeUserRole:p.b.storeUserRole,
    verifyUatSessionIdentity:p.b.verifyUatSessionIdentity,
    fetchMe:me,apiFetch:request,fetch:raw,console:{log:()=>{}},
    navigate:r=>nav.push(r),setUser:v=>states.push(["User",v]),
    setResumeData:v=>states.push(["Resume",v]),setInsights:v=>states.push(["Insights",v]),
    setEngagement:v=>states.push(["Engagement",v]),setWeeklyImprovement:v=>states.push(["Weekly",v]),
    useEffect:f=>{cleanup=f();}
  };
  // The original contains only this dev logging conditional; remove its
  // environment expression, not its request/control flow, for VM script evaluation.
  const body=source.slice(begin,end).replace("import.meta.env.DEV","false");
  vm.runInNewContext(stripTypeScriptTypes(body),c);
  return {states,nav,cleanup,mounted};
}
{
  // Original starts all four direct reads even when shared UAT origin is disabled;
  // delayed identity/data of the old student are delivered under the replacement.
  const p=await load(patched);seed(p);const d=deferred(),m=deferred(),calls=[];
  const h=dashboardPageEffect(original,p,{me:()=>m.promise,raw:async(u,o)=>{calls.push([u,o.headers.Authorization]);return {ok:true,json:()=>d.promise};}});
  assert.deepEqual(calls,dashboardReads.map(path=>[p.api.API_BASE+path,"Bearer old-synthetic-token"]));
  p.a.storeToken("replacement-synthetic-token");p.b.storeUserRole("student");
  m.resolve(identity("admin","old@example.invalid"));d.resolve({old:true});await tick();
  assert.equal(p.b.getUserRole(),"admin");assert.equal(h.states.length,5);assert.equal(p.a.getToken(),"replacement-synthetic-token");baseline++;
}
{
  const p=await load(patched);seed(p);const d=deferred();
  const h=dashboardPageEffect(original,p,{me:()=>d.promise,raw:async()=>({ok:true,json:async()=>null})});
  p.a.storeToken("replacement-synthetic-token");d.reject(Error("old request failed"));await tick();
  assert.equal(p.a.getToken(),null);assert.deepEqual(h.nav,["/account"]);baseline++;
}
assert.ok(patched[dashboardPage].includes("<DashboardContent key={revision} revision={revision} />"));
assert.ok(patched[dashboardPage].includes("if (!user || !session.isCurrent())"));
function recs(src,values){
  const source=src[dashboardPage],begin=source.indexOf("  const fixItems = "),end=source.indexOf("\n\n  const strongest",begin);
  assert.ok(begin>=0&&end>begin);
  const expr=stripTypeScriptTypes(source.slice(begin,end)+"\nfixItems;");
  return JSON.parse(JSON.stringify(vm.runInNewContext(expr,{dashboardData:{recommended_words:values}})));
}
{
  const prior=recs(original,[{word:"synthetic",word_id:7,module:"MathSprint"}]);
  assert.match(prior[0].href,/wordsprint/);baseline++;
}
for(const [module,id,expected] of [
  ["SpellingSprint",7,"spellingsprint"],["WordSprint",8,"wordsprint"],
  ["MathSprint",7,null],["GrammarSprint",7,null],["NVR",7,null],
  [undefined,7,null],["unknown",7,null],["WordSprint",undefined,null],
  ["WordSprint","7&mode=other",null],["WordSprint",0,null],
  ["SpellingSprint",-1,null],["SpellingSprint",1.5,null],
  ["WordSprint",Infinity,null],["WordSprint",Number.MAX_SAFE_INTEGER+1,null],
]){
  const values=recs(patched,[{word:"synthetic",word_id:id,module,reason:"synthetic"}]);
  if(expected)assert.deepEqual(values,[{word:"synthetic",word_id:id,module,reason:"synthetic",href:"/practice/session/"+expected+"?word_id="+id+"&mode=micro"}]);
  else assert.deepEqual(values,[]);
  repair++;
}
for(const values of [null,{},[null]]){assert.deepEqual(recs(patched,values),[]);repair++;}
{
  const sample=[{word:"invalid",word_id:1,module:"NVR"},...Array.from({length:6},(_,i)=>({word:"synthetic",word_id:i+1,module:i%2?"WordSprint":"SpellingSprint"}))];
  assert.deepEqual(recs(patched,sample).map(x=>x.word_id),[1,2,3,4]);repair++;
}

// The real API and real verification helper are exercised for each persona.
for(const role of ["student","teacher","admin"]){
  const calls=[];
  const p=await load(enabled,testOrigin,async(url,o)=>{
    const headers=new Headers(o.headers);assert.equal(headers.get("Authorization"),"Bearer old-synthetic-token");
    assert.equal(o.credentials,"omit");assert.equal(o.redirect,"error");assert.equal(o.method??"GET","GET");
    const path=new URL(url).pathname;assert.equal(new URL(url).origin,testOrigin);calls.push(path);
    return {ok:true,status:200,json:async()=>path==="/me"?identity(role):{section:path}};
  });
  seed(p,"admin","wrong@example.invalid");
  const h=dashboardPageEffect(patched,p);await tick();
  assert.deepEqual(calls,["/me",...dashboardReads]);assert.equal(h.states.length,5);
  assert.equal(h.states[0][0],"User");assert.equal(h.states[0][1].email,email);
  for(let i=0;i<4;i++){const value=h.states.find(([k])=>k===stateKeys[i]);assert.equal(value[1].section,dashboardReads[i]);}
  assert.equal(p.b.getUserRole(),role);assert.equal(p.b.isAdmin(),role==="admin");assert.deepEqual(h.nav,[]);
  repair++;
}
// Invalid identity and disabled origin must not trigger supplemental reads.
for(const mode of ["disabled","unauthorized","invalid","missing-role","identity-error","anonymous","stale-anonymous"]){
  const calls=[];
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(url,o)=>{
    calls.push(new URL(url).pathname);
    if(mode==="identity-error")throw Error("synthetic transport");
    return {ok:mode!=="unauthorized",status:mode==="unauthorized"?401:200,json:async()=>mode==="invalid"?{email:"bad@example.invalid",role:"owner"}:mode==="missing-role"?{email}:identity("student")};
  });
  if(!mode.includes("anonymous"))seed(p);
  const snapshot={token:p.a.getToken(),revision:p.a.getSessionRevision()};
  if(mode==="stale-anonymous")p.a.storeToken("replacement-synthetic-token");
  const h=dashboardPageEffect(patched,p,{snapshot});await tick();
  assert.deepEqual(calls,["disabled","anonymous","stale-anonymous"].includes(mode)?[]:["/me"]);
  assert.deepEqual(h.states,[]);
  assert.deepEqual(h.nav,mode==="stale-anonymous"?[]:["/account"]);
  assert.equal(p.a.getToken(),mode==="stale-anonymous"?"replacement-synthetic-token":null);
  repair++;
}
// Hold identity response at each async stage, or complete it after replacement/ABA/unmount.
for(const mode of ["replace-response","replace-body","reject-response","reject-body","aba","cancelled","logout"]){
  const pending=deferred(),calls=[];
  const p=await load(enabled,testOrigin,async(url,o)=>{
    const path=new URL(url).pathname;calls.push(path);assert.equal(path,"/me");
    return ["replace-response","reject-response","aba","logout"].includes(mode)?pending.promise:{ok:true,json:()=>pending.promise};
  });
  seed(p,"student","current@example.invalid");
  const h=dashboardPageEffect(patched,p);await tick();
  if(mode==="cancelled")h.cleanup();
  else if(mode==="logout")p.a.logout();
  else if(mode==="aba"){p.dispatchStorage("access_token","alternate");p.dispatchStorage("access_token","old-synthetic-token");}
  else {p.a.storeToken("replacement-synthetic-token");p.b.storeUserRole("teacher");p.b.storeUserEmail("replacement@example.invalid");}
  const before={token:p.a.getToken(),role:p.b.getUserRole(),email:p.b.getUserEmail()};
  if(mode.startsWith("reject"))pending.reject(Error("obsolete identity response"));
  else pending.resolve(["replace-response","aba","logout"].includes(mode)?{ok:true,json:async()=>identity("admin")}:identity("admin"));
  await tick();assert.deepEqual(calls,["/me"]);assert.deepEqual(h.states,[]);assert.deepEqual(h.nav,[]);
  assert.deepEqual({token:p.a.getToken(),role:p.b.getUserRole(),email:p.b.getUserEmail()},before);
  repair++;
}
// Supplemental requests remain guarded after BOTH fetch and JSON boundaries.
for(const mode of ["replace-response","replace-body","aba","cancelled","logout","http-error","body-error"]){
  const pending=deferred(),calls=[];
  const p=await load(enabled,testOrigin,async(url,o)=>{
    const path=new URL(url).pathname;calls.push(path);
    assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    if(path==="/me")return {ok:true,json:async()=>identity("student")};
    if(mode==="http-error")return {ok:false,status:503,json:async()=>assert.fail("unchecked response")};
    if(mode==="body-error")return {ok:true,json:async()=>{throw Error("synthetic invalid JSON");}};
    return mode==="replace-response"?pending.promise:{ok:true,json:()=>pending.promise};
  });
  seed(p);const h=dashboardPageEffect(patched,p);await tick();
  assert.deepEqual(calls,["/me",...dashboardReads]);assert.equal(h.states[0][0],"User");
  if(mode.startsWith("replace"))p.a.storeToken("replacement-synthetic-token");
  if(mode==="aba"){p.dispatchStorage("access_token","alternate");p.dispatchStorage("access_token","old-synthetic-token");}
  if(mode==="cancelled")h.cleanup();
  if(mode==="logout")p.a.logout();
  pending.resolve(mode==="replace-response"?{ok:true,json:async()=>({old:true})}:{old:true});await tick();
  if(mode==="http-error"){
    assert.equal(h.states.length,5);assert.ok(h.states.slice(1).every(([,v])=>v===null));
  } else assert.equal(h.states.length,1);
  assert.deepEqual(h.nav,[]);repair++;
}

// Real purchase handler isolated in a VM; never open a real external URL.
for(const mode of ["current","replacement","aba","logout","unmounted"]){
  const p=await load(patched);seed(p);
  const source=patched[dashboardPage],begin=source.indexOf("const handleBuyClick = "),end=source.indexOf("\n                  };",begin);
  assert.ok(begin>=0&&end>begin);
  const expression=source.slice(begin,end+21)+"\nhandleBuyClick;";
  const opens=[],session=p.a.bindUatSession(p.a.getToken(),p.a.getSessionRevision()),mounted={current:mode!=="unmounted"};
  const handler=vm.runInNewContext(expression,{session,mounted,purchase:{url:"https://synthetic.example.invalid"},window:{open:(...args)=>opens.push(args)}});
  if(mode==="replacement")p.a.storeToken("replacement");
  if(mode==="aba"){p.dispatchStorage("access_token","alternate");p.dispatchStorage("access_token","old-synthetic-token");}
  if(mode==="logout")p.a.logout();
  handler();
  assert.deepEqual(opens,mode==="current"?[["https://synthetic.example.invalid","_blank","noopener"]]:[]);repair++;
}
// A role refresh must not approve an old admin after the verification
// helper resolves but before the compatibility wrapper resumes.
{
  const p=await load(patched);seed(p);const d=deferred();
  const result=p.b.verifyAdminSession(p.a.getToken(),()=>d.promise);
  d.resolve(identity("admin"));
  queueMicrotask(()=>p.a.storeToken("replacement-synthetic-token"));
  assert.equal(await result,false);assert.equal(p.b.isAdmin(),false);repair++;
}
// Comprehension/Grammar exact source handlers: synthetic fixtures and the
// actual shared API in memory only. Verify historical defect and write parity.
const compPath="src/pages/ComprehensionSprintSession.tsx",grammarPath="src/pages/GrammarSprintSession.tsx";
function extractPlain(src,name){
  const m=new RegExp("^([ ]*)function "+name+"\\(","m").exec(src);assert.ok(m,name);
  const begin=m.index+m[1].length,end=src.indexOf("\n"+m[1]+"}\n",begin);assert.ok(end>begin,name);
  return stripTypeScriptTypes("("+src.slice(begin,end+m[1].length+2)+")");
}
const plain=(v)=>JSON.parse(JSON.stringify(v));
function subjectEnv(src,p,subject,request=p.api.apiFetch){
  const path=subject==="comprehension"?compPath:grammarPath,source=src[path];
  const cq={id:17,question_text:"Synthetic passage question",options:["a","b"],hint:"synthetic"};
  const gq={question_id:17,lesson_id:11,question_text:"Synthetic grammar question",options:["a","b"]};
  const question=subject==="comprehension"?cq:gq;
  const guard=p.a.bindUatSession(p.a.getToken(),p.a.getSessionRevision()),events=[],mounted={current:true};
  const c={API_BASE:p.api.API_BASE,apiFetch:request,fetch:()=>assert.fail("raw fetch"),session:guard,mounted,
    isLiveCurrent:()=>mounted.current&&guard.isCurrent(),getToken:p.a.getToken,getSessionRevision:p.a.getSessionRevision,
    token:p.a.getToken(),revision:p.a.getSessionRevision(),navigator:{},navigate:v=>events.push(["Navigate",v]),
    currentPassageId:11,currentIdx:0,questions:[cq,{...cq,id:18}],passageTitle:"Synthetic passage",
    question,currentLessonId:"11",sessionIdRef:{current:"synthetic-session"},selectedOption:"A",loading:false,submitting:false,submitted:false,
    loadedQuestion:{current:subject==="comprehension"?{passageId:"11",question}:question},
    submissionClaimed:{current:false},submissionInFlight:{current:false},passageRequest:{current:0},lessonRequest:{current:0},catalogRequest:{current:0},summaryRequest:{current:0},
    getPassageState:()=>"new",initialPassageId:null,requestedLessonId:null,phase:"reading",score:1,totalAnswered:1,MASTERY_THRESHOLD:80,
    passages:[],unlockStatus:{"12":true},sessionSummary:{mastered:true},summaries:{},lessonProgress:null,queuedQuestion:null,totalQuestions:2,
    getGrammarLessonMeta:()=>null,normalizeComprehensionLevel:()=>"Foundation",sortByComprehensionLevel:x=>x,
    getComprehensionLevelMastery:()=>({}),getComprehensionLevelUnlocks:()=>({Foundation:true,Intermediate:false,Advanced:false}),isAdmin:p.b.isAdmin,
    console:{error:()=>{}},
  };
  for(const key of ["Loading","Submitting","Error","Phase","CurrentPassageId","PassageTitle","PassageText","CurrentIdx","Score","TotalAnswered","Answers","SelectedOption","Submitted","IsCorrect","CorrectAnswer","FeedbackHint","FeedbackExplanation","Questions","SessionSummary","PassagesLoading","PassagesError","Passages","Summaries","UnlockStatus","SelectedPassageId","Courses","LessonMeta","CurrentLessonId","QuestionNumber","TotalQuestions","Question","QueuedQuestion","Completed","CorrectOption","LessonProgress"])c["set"+key]=v=>events.push([key,v]);
  const fn=(name)=>vm.runInNewContext(extractLearner(source,name),c);
  if(subject==="comprehension"){
    c.normalizeCompQuestion=vm.runInNewContext(extractPlain(source,"normalizeCompQuestion"),c);
    c.resolveInitialPassageId=vm.runInNewContext(extractPlain(source,"resolveInitialPassageId"),c);
    c.getNextUnlockedPassage=vm.runInNewContext(extractPlain(source,"getNextUnlockedPassage"),c);
    c.fetchAllSummaries=fn("fetchAllSummaries");c.finishAndFetchSummary=fn("finishAndFetchSummary");c.startPassage=fn("startPassage");
    c.backToSelect=vm.runInNewContext(extractPlain(source,"backToSelect"),c);
  } else {
    for(const name of ["normalizeGrammarQuestion","normalizeGrammarCourses","flattenLessons","normalizeCorrectLetter"])c[name]=vm.runInNewContext(extractPlain(source,name),c);
    c.loadQuestion=fn("loadQuestion");
  }
  return {c,events,fn};
}
const subjectGrade=(events)=>events.filter(([k,v])=>k==="Submitted"&&v===true);
for(const subject of ["comprehension","grammar"]){
  const endpoint=subject==="comprehension"?"/practice/comprehension/answer":"/practice/grammar/submit";
  const expected=subject==="comprehension"?{passage_id:11,question_id:17,selected_answer:"A"}:{lesson_id:11,question_id:17,selected_option:"A",session_id:"synthetic-session"};
  const response=subject==="comprehension"?{correct:true,correct_answer:"A"}:{correct:true,correct_option:"A",lesson_progress:{completed:false},next_question:{question_id:18,lesson_id:11,question_text:"Synthetic next",options:["a","b"]}};
  const calls=[];
  const old=await load(enabled,testOrigin,async(u,o)=>{calls.push({path:new URL(u).pathname,body:JSON.parse(o.body),token:new Headers(o.headers).get("Authorization")});return {ok:true,json:async()=>response};});
  seed(old);const originalEnv=subjectEnv(original,old,subject);
  old.a.storeToken("replacement-synthetic-token");
  await originalEnv.fn("submitAnswer")();
  assert.deepEqual(calls,[{path:endpoint,body:expected,token:"Bearer replacement-synthetic-token"}]);assert.equal(subjectGrade(originalEnv.events).length,1);baseline++;
  calls.length=0;const same=subjectEnv(original,old,subject);
  await Promise.all([same.fn("submitAnswer")(),same.fn("submitAnswer")()]);
  assert.equal(calls.length,2);baseline++;
  for(const mode of ["success","disabled","replacement","aba","body-replacement","response-replacement","unmounted","scope","http-error","network-error","missing-grade","double-click","old-question","wrong-id","already-submitted","loading"]){
    const arrived=deferred(),posts=[];
    const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
      const h=new Headers(o.headers);
      assert.equal(h.get("Authorization"),"Bearer old-synthetic-token");assert.equal(o.credentials,"omit");assert.equal(o.redirect,"error");
      posts.push({path:new URL(u).pathname,method:o.method,body:JSON.parse(o.body)});
      if(mode==="network-error")throw Error("synthetic outage");
      if(mode==="response-replacement"||mode==="double-click")return arrived.promise;
      return {ok:mode!=="http-error",status:mode==="http-error"?503:200,json:()=>["aba","body-replacement","scope"].includes(mode)?arrived.promise:Promise.resolve(mode==="missing-grade"?{}:response)};
    });
    seed(p);const h=subjectEnv(patched,p,subject),c=h.c;
    if(mode==="replacement")p.a.storeToken("replacement-synthetic-token");
    if(mode==="unmounted")h.c.mounted.current=false;
    if(mode==="old-question")c.loadedQuestion.current=null;
    if(mode==="wrong-id"){if(subject==="comprehension")c.currentPassageId=99;else c.currentLessonId="99";}
    if(mode==="already-submitted")c.submitted=true;
    if(mode==="loading")c.loading=true;
    const run=h.fn("submitAnswer"),first=run();
    if(["aba","body-replacement","scope","response-replacement","double-click"].includes(mode)){
      await tick();assert.equal(posts.length,1);
      if(mode==="double-click")await run();
      else if(mode==="aba"){p.dispatchStorage("access_token","alternate");p.dispatchStorage("access_token","old-synthetic-token");}
      else if(mode==="scope"){if(subject==="comprehension")c.passageRequest.current++;else c.lessonRequest.current++;}
      else p.a.storeToken("replacement-synthetic-token");
      arrived.resolve(["response-replacement","double-click"].includes(mode)?{ok:true,json:async()=>response}:response);
    }
    await first;await run();
    const called=!["disabled","replacement","unmounted","old-question","wrong-id","already-submitted","loading"].includes(mode);
    assert.deepEqual(posts,called?[{path:endpoint,method:"POST",body:expected}]:[]);
    assert.equal(subjectGrade(h.events).length,["success","double-click"].includes(mode)?1:0);
    repair++;
  }
}

// Grammar wrong-lesson responses cannot load/queue another lesson or
// report completion based merely on absence of a queued question.
{
  const p=await load(patched);seed(p);
  const sample={question_id:18,lesson_id:99,question_text:"Wrong lesson",options:["a"]};
  const old=subjectEnv(original,p,"grammar",async()=>({ok:true,json:async()=>sample}));
  await old.fn("loadQuestion")("11",null);
  assert.equal(old.events.find(([k,v])=>k==="Question"&&v)[1].lesson_id,99);baseline++;
  const plainOld=vm.runInNewContext(extractPlain(original[grammarPath],"advanceQuestion"),old.c);
  plainOld();assert.ok(old.events.some(([k,v])=>k==="Completed"&&v===true));baseline++;
  const h=subjectEnv(patched,p,"grammar",async()=>({ok:true,json:async()=>sample}));
  await h.fn("loadQuestion")("11",null);
  assert.equal(h.events.filter(([k,v])=>k==="Question"&&v).length,0);
  assert.ok(h.events.some(([k])=>k==="Error"));repair++;
  const submit=subjectEnv(patched,p,"grammar",async()=>({ok:true,json:async()=>({correct:true,next_question:sample})}));
  await submit.fn("submitAnswer")();assert.equal(subjectGrade(submit.events).length,0);assert.equal(submit.c.submissionClaimed.current,true);repair++;
}
for(const mode of ["complete","unconfirmed","next","wrong-next","stale","inflight"]){
  const p=await load(patched);seed(p);const h=subjectEnv(patched,p,"grammar");
  const c=h.c;c.submitted=true;c.lessonProgress=mode==="complete"?{completed:true}:null;
  if(mode==="next"||mode==="wrong-next")c.queuedQuestion={...c.question,question_id:18,lesson_id:mode==="wrong-next"?99:11};
  if(mode==="stale")p.a.logout();
  if(mode==="inflight")c.submissionInFlight.current=true;
  const run=vm.runInNewContext(extractPlain(patched[grammarPath],"advanceQuestion"),c);run();run();
  assert.equal(h.events.filter(([k,v])=>k==="Completed"&&v===true).length,mode==="complete"?1:0);
  assert.equal(h.events.filter(([k,v])=>k==="Question"&&v).length,mode==="next"?1:0);
  repair++;
}

// Exact loader/next/summary code, including current generation checks.
const readSpecs=[
  {subject:"comprehension",name:"startPassage",args:[{passage_id:11,title:"Synthetic"}],route:"/practice/comprehension/start?passage_id=11",value:{passage_text:"Synthetic",questions:[{id:17,question_text:"Synthetic",options:["a","b"]}]},delivered:e=>e.some(([k,v])=>k==="Questions"&&Array.isArray(v)&&v.length>0)},
  {subject:"comprehension",name:"nextQuestion",args:[],route:"/practice/comprehension/question?passage_id=11&exclude_question_id=17",value:{id:18,question_text:"Synthetic next",options:["a","b"]},delivered:e=>e.some(([k,v])=>k==="Questions"&&Array.isArray(v)&&v.length>0)},
  {subject:"comprehension",name:"finishAndFetchSummary",args:[],route:"/practice/comprehension/passage-summary?passage_id=11",value:{correct:2,attempted:3,accuracy:67,mastered:false},delivered:e=>e.some(([k,v])=>k==="SessionSummary"&&v!=null)},
  {subject:"grammar",name:"loadQuestion",args:["11",null],route:"/practice/grammar/question?lesson_id=11&session_id=synthetic-session",value:{question_id:17,lesson_id:11,question_text:"Synthetic",options:["a","b"]},delivered:e=>e.some(([k,v])=>k==="Question"&&v!=null)},
];
for(const spec of readSpecs)for(const mode of ["success","disabled","replacement","late-response","late-body","superseded","unmounted","http-error"]){
  const d=deferred(),calls=[];
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
    assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    assert.equal(o.credentials,"omit");assert.equal(o.redirect,"error");assert.equal(o.method??"GET","GET");
    const path=new URL(u);calls.push(path.pathname+path.search);
    if(mode==="late-response")return d.promise;
    return {ok:mode!=="http-error",status:mode==="http-error"?503:200,json:()=>["late-body","superseded"].includes(mode)?d.promise:Promise.resolve(spec.value)};
  });
  seed(p);const h=subjectEnv(patched,p,spec.subject),c=h.c;
  c.submitted=true;c.submissionClaimed.current=true;
  if(mode==="replacement")p.a.storeToken("replacement");
  if(mode==="unmounted")c.mounted.current=false;
  const active=h.fn(spec.name)(...spec.args);
  if(["late-response","late-body","superseded"].includes(mode)){
    await tick();assert.deepEqual(calls,[spec.route]);
    if(mode==="superseded"){if(spec.subject==="comprehension")c.passageRequest.current++;else c.lessonRequest.current++;}
    else p.a.storeToken("replacement");
    d.resolve(mode==="late-response"?{ok:true,json:async()=>spec.value}:spec.value);
  }
  await active;
  assert.deepEqual(calls,["disabled","replacement","unmounted"].includes(mode)?[]:[spec.route]);
  assert.equal(spec.delivered(h.events),mode==="success");
  if(spec.name==="nextQuestion"&&mode==="success"){
    assert.equal(c.loadedQuestion.current.question.id,18);
    assert.ok(h.events.some(([k,v])=>k==="CurrentIdx"&&v===1));
  }
  if(spec.name==="finishAndFetchSummary"&&mode==="http-error")assert.ok(h.events.some(([k,v])=>k==="Error"&&/could not be confirmed/.test(v)));
  repair++;
}
{
  const p=await load(patched);seed(p);
  const old=subjectEnv(original,p,"comprehension",async()=>{throw Error("synthetic outage");});
  await old.fn("finishAndFetchSummary")();
  assert.ok(old.events.some(([k,v])=>k==="SessionSummary"&&v?.mastered));baseline++;
  const fixed=subjectEnv(patched,p,"comprehension",async()=>{throw Error("synthetic outage");});fixed.c.submitted=true;
  await fixed.fn("finishAndFetchSummary")();
  assert.ok(!fixed.events.some(([k,v])=>k==="SessionSummary"&&v?.mastered));repair++;
}

// Actual chained catalog/summary effects: never start a second request from
// old principal data or publish delayed unlocks and selections.
for(const mode of ["success","disabled","catalog-late","summary-late","summary-superseded","unmounted"]){
  const d=deferred(),calls=[];
  const passages=[{passage_id:11,title:"Synthetic A",difficulty:"Foundation"},{passage_id:12,title:"Synthetic B",difficulty:"Foundation"}];
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
    assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    const path=new URL(u);calls.push(path.pathname+path.search);
    if(path.pathname.endsWith("/passages"))return {ok:true,json:()=>mode==="catalog-late"?d.promise:Promise.resolve(passages)};
    return {ok:true,json:()=>["summary-late","summary-superseded","unmounted"].includes(mode)?d.promise:Promise.resolve({correct:1,attempted:2,accuracy:50,mastered:false})};
  });
  seed(p);const h=subjectEnv(patched,p,"comprehension");
  const run=h.fn("fetchPassages")();
  await tick();
  if(mode==="catalog-late"||mode==="summary-late")p.a.storeToken("replacement");
  if(mode==="summary-superseded")h.c.summaryRequest.current++;
  if(mode==="unmounted")h.c.mounted.current=false;
  d.resolve(mode==="catalog-late"?passages:{correct:2,attempted:2,accuracy:100,mastered:true});
  await run;
  const expected=mode==="disabled"?[]:["/practice/comprehension/passages",...(mode==="catalog-late"?[]:passages.map(x=>"/practice/comprehension/passage-summary?passage_id="+x.passage_id))];
  assert.deepEqual(calls,expected);
  assert.equal(h.events.filter(([k])=>k==="Summaries").length,mode==="success"?1:0);
  assert.equal(h.events.filter(([k])=>k==="UnlockStatus").length,mode==="success"?1:0);
  assert.equal(h.events.filter(([k])=>k==="SelectedPassageId").length,mode==="success"?1:0);
  if(mode==="success"){
    const map=h.events.find(([k])=>k==="Summaries")[1];assert.equal(map["11"].mastered,false);assert.equal(map["12"].accuracy,50);
  }
  repair++;
}

// Exact Grammar bootstrap (courses -> resume -> question), mock network only.
// Pending intermediate response cannot initiate a follow-up under replacement.
for(const mode of ["success","disabled","courses-late","resume-late","question-late","cancelled","anonymous","stale-anonymous"]){
  const d=deferred(),calls=[],course=[{course_name:"Synthetic grammar",lessons:[{lesson_id:11,lesson_name:"Synthetic lesson"}]}];
  const q={question_id:17,lesson_id:11,question_text:"Synthetic",options:["a","b"]};
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
    assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    const path=new URL(u),label=path.pathname.split("/").at(-1);calls.push(path.pathname+path.search);
    const value=label==="courses"?course:label==="resume"?{lesson_id:11}:q;
    return {ok:true,json:()=>mode===label+"-late"||mode==="cancelled"&&label==="resume"?d.promise:Promise.resolve(value)};
  });
  if(!mode.includes("anonymous"))seed(p);
  const h=subjectEnv(patched,p,"grammar"),c=h.c;
  if(mode==="stale-anonymous")p.a.storeToken("replacement");
  let cleanup;c.useEffect=f=>{cleanup=f();};
  const source=patched[grammarPath],begin=source.indexOf("  useEffect(() => {"),end=source.indexOf(");",source.indexOf("  }, [navigate, requestedLessonId, token, revision]",begin))+2;
  assert.ok(begin>=0&&end>begin);
  vm.runInNewContext(stripTypeScriptTypes(source.slice(begin,end)),c);
  await tick();
  if(mode.endsWith("-late"))p.a.storeToken("replacement");
  if(mode==="cancelled")cleanup();
  d.resolve(mode==="courses-late"?course:mode==="resume-late"||mode==="cancelled"?{lesson_id:11}:q);await tick();
  const all=["/practice/grammar/courses","/practice/grammar/resume","/practice/grammar/question?lesson_id=11&session_id=synthetic-session"];
  const count=["disabled","anonymous","stale-anonymous"].includes(mode)?0:mode==="courses-late"?1:["resume-late","cancelled"].includes(mode)?2:3;
  assert.deepEqual(calls,all.slice(0,count));
  assert.equal(h.events.filter(([k,v])=>k==="Question"&&v!=null).length,mode==="success"?1:0);
  assert.deepEqual(h.events.filter(([k])=>k==="Navigate").map(([,v])=>v),mode==="anonymous"?["/login"]:[]);
  repair++;
}

// Actual second load supersedes the first (not merely a mock generation bump).
for(const subject of ["comprehension","grammar"]){
  const d=deferred(),calls=[];
  const p=await load(enabled,testOrigin,async(u,o)=>{
    const path=new URL(u);calls.push(path.search);
    const id=Number(path.searchParams.get(subject==="comprehension"?"passage_id":"lesson_id"));
    const value=subject==="comprehension"?{passage_text:"Synthetic "+id,questions:[{id,question_text:"Synthetic",options:["a","b"]}]}:{question_id:id,lesson_id:id,question_text:"Synthetic",options:["a","b"]};
    return {ok:true,json:()=>id===11?d.promise:Promise.resolve(value)};
  });
  seed(p);const h=subjectEnv(patched,p,subject);
  const run=h.fn(subject==="comprehension"?"startPassage":"loadQuestion");
  const old=run(...(subject==="comprehension"?[{passage_id:11,title:"A"}]:["11",null]));await tick();
  await run(...(subject==="comprehension"?[{passage_id:12,title:"B"}]:["12",null]));
  d.resolve(subject==="comprehension"?{passage_text:"Old",questions:[{id:11,question_text:"Old",options:["a"]}]}:{question_id:11,lesson_id:11,question_text:"Old",options:["a"]});await old;
  const delivered=h.events.filter(([k,v])=>subject==="comprehension"?k==="Questions"&&Array.isArray(v)&&v.length:k==="Question"&&v);
  assert.equal(delivered.length,1);assert.equal(subject==="comprehension"?delivered[0][1][0].id:delivered[0][1].lesson_id,12);
  assert.equal(calls.length,2);repair++;
}

// The old UI must neither select another passage nor fall back after a stale
// next-passage response/rejection.
for(const mode of ["success","fallback","replacement","late-response","late-body","late-rejection","superseded","not-mastered"]){
  const p=await load(patched);seed(p);const d=deferred(),calls=[],starts=[];
  const h=subjectEnv(patched,p,"comprehension",async(u,o)=>{
    calls.push(u);assert.equal(u,p.api.API_BASE+"/practice/comprehension/next-passage?current_passage_id=11");
    if(["late-response","late-rejection"].includes(mode))return d.promise;
    return {ok:mode!=="fallback",json:()=>["late-body","superseded"].includes(mode)?d.promise:Promise.resolve({passage_id:12})};
  });
  h.c.phase="finished";h.c.passages=[{passage_id:11,title:"A"},{passage_id:12,title:"B"}];
  h.c.startPassage=async x=>starts.push(x.passage_id);
  if(mode==="replacement")p.a.logout();
  if(mode==="not-mastered")h.c.sessionSummary={mastered:false};
  const active=h.fn("handleNextPassage")();await tick();
  if(mode.startsWith("late"))p.a.storeToken("replacement");
  if(mode==="superseded")h.c.passageRequest.current++;
  if(mode==="late-rejection")d.reject(Error("obsolete"));
  else d.resolve(mode==="late-response"?{ok:true,json:async()=>({passage_id:12})}:{passage_id:12});
  await active;
  assert.deepEqual(starts,["success","fallback"].includes(mode)?[12]:[]);
  assert.equal(calls.length,["replacement","not-mastered"].includes(mode)?0:1);repair++;
}

// Alternate Account sign-in: the exact source functions execute against the
// existing offline authentication modules. No production identity or network.
const accountPath="src/pages/Account.tsx";
function accountEnv(src,p,login,me,registration=async()=>({access_token:bearer})){
  const source=src[accountPath],events=[],token=p.a.getToken(),revision=p.a.getSessionRevision?.();
  const c={token,revision,session:p.a.bindUatSession?.(token,revision),mounted:{current:true},loginInFlight:{current:false},
    loginUser:login,fetchMe:me,registerUser:registration,authenticateUatPersona:p.b.authenticateUatPersona,
    verifyUatSessionIdentity:p.b.verifyUatSessionIdentity,getToken:p.a.getToken,getSessionRevision:p.a.getSessionRevision,
    storeToken:p.a.storeToken,storeUserEmail:p.b.storeUserEmail,storeUserRole:p.b.storeUserRole,logout:p.a.logout,
    handlePostAuthRedirect:()=>events.push(["Navigate","/dashboard"]),navigate:v=>events.push(["Navigate",v]),
    setVerified:v=>events.push(["Verified",v]),setLoading:v=>events.push(["Loading",v]),setErrorMsg:v=>events.push(["Error",v])};
  const form=(values={email,password:"synthetic-pass",name:"Synthetic",confirm:"synthetic-pass"})=>({preventDefault(){},currentTarget:{elements:{namedItem:key=>({value:values[key]})}}});
  return {c,events,form,asyncFn:name=>vm.runInNewContext(extractLearner(source,name),c),fn:name=>vm.runInNewContext(extractPlain(source,name),c)};
}
{
  const p=await load(original),d=deferred(),h=accountEnv(original,p,signin,()=>d.promise);
  const a=h.asyncFn("handleLogin")(h.form());await tick();assert.equal(p.a.getToken(),bearer);d.reject(Error("synthetic outage"));await a;
  assert.equal(p.a.getToken(),bearer);assert.equal(h.events.filter(([k])=>k==="Navigate").length,0);baseline++;
}
{
  const p=await load(original),h=accountEnv(original,p,signin,()=>assert.fail("registration did not verify"),async()=>({access_token:bearer}));
  await h.asyncFn("handleRegister")(h.form());assert.equal(p.a.getToken(),bearer);assert.equal(h.events.filter(([k])=>k==="Navigate").length,1);baseline++;
}
for(const role of ["student","teacher","admin"]){
  const p=await load(patched),d=deferred(),h=accountEnv(patched,p,signin,t=>{assert.equal(t,bearer);assertCleared(p);return d.promise;});
  const run=h.asyncFn("handleLogin")(h.form());await tick();assertCleared(p);d.resolve(identity(role));await run;
  assert.equal(p.a.getToken(),bearer);assert.equal(p.b.getUserRole(),role);assert.equal(p.b.isAdmin(),role==="admin");
  assert.deepEqual(h.events.filter(([k])=>k==="Navigate"),[["Navigate","/dashboard"]]);
  const v=h.events.find(([k])=>k==="Verified")[1];assert.equal(v.token,bearer);assert.equal(v.revision,p.a.getSessionRevision());assert.equal(v.identity.role,role);repair++;
}
for(const [login,me] of invalid){
  const p=await load(patched),h=accountEnv(patched,p,login,me);await h.asyncFn("handleLogin")(h.form());
  assertCleared(p);assert.equal(h.events.filter(([k])=>k==="Navigate"||k==="Verified").length,0);assert.ok(h.events.some(([k,v])=>k==="Error"&&v));repair++;
}
for(const mode of ["signin-replaced","me-replaced","signin-unmount","me-unmount","me-aba","duplicate","stale-anonymous","stale-logout","empty"]){
  const p=await load(patched),d=deferred(),calls=[];
  const h=accountEnv(patched,p,()=>{calls.push("login");return mode.startsWith("signin")?d.promise:signin();},()=>{calls.push("me");return d.promise;});
  if(mode==="stale-anonymous")p.a.storeToken("replacement");
  if(mode==="stale-logout"){p.a.logout();} // Same null token, changed revision.
  const fn=h.asyncFn("handleLogin"),run=fn(mode==="empty"?h.form({email:"",password:""}):h.form());await tick();
  if(mode.endsWith("replaced"))p.a.storeToken("replacement");
  if(mode.endsWith("unmount"))h.c.mounted.current=false;
  if(mode==="me-aba"){p.a.storeToken("replacement");p.a.logout();}
  if(mode==="duplicate")await fn(h.form());
  d.resolve(mode.startsWith("signin")?{access_token:bearer}:identity("student"));await run;
  assert.equal(calls.filter(x=>x==="login").length,["stale-anonymous","stale-logout","empty"].includes(mode)?0:1);
  assert.equal(h.events.filter(([k])=>k==="Navigate").length,mode==="duplicate"?1:0);
  assert.equal(p.a.getToken(),mode==="duplicate"?bearer:mode.endsWith("replaced")||mode==="stale-anonymous"?"replacement":null);
  repair++;
}
for(const mode of ["current","replacement","aba","unmounted"]){
  const p=await load(patched);seed(p);const h=accountEnv(patched,p,signin,fail),action=h.fn("handleSignOut");
  if(mode==="replacement")p.a.storeToken("replacement");
  if(mode==="aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="unmounted")h.c.mounted.current=false;
  action();assert.equal(h.events.filter(([k])=>k==="Navigate").length,mode==="current"?1:0);
  assert.equal(p.a.getToken(),mode==="current"?null:mode==="replacement"?"replacement":"old-synthetic-token");repair++;
}
// Verify the actual resume effect, and evaluate the exact render mask.
for(const mode of ["student","teacher","admin","invalid","failed","replacement","aba","cancelled","anonymous"]){
  const p=await load(patched);if(mode!=="anonymous")seed(p);const d=deferred(),h=accountEnv(patched,p,signin,()=>d.promise);
  let cleanup;h.c.useEffect=f=>{cleanup=f();};
  const source=patched[accountPath],start=source.indexOf("  useEffect(() => {\n    let cancelled = false;"),end=source.indexOf(");",source.indexOf("  }, [token, revision]",start))+2;
  assert.ok(start>=0&&end>start);vm.runInNewContext(stripTypeScriptTypes(source.slice(start,end)),h.c);
  if(mode==="replacement")p.a.storeToken("replacement");
  if(mode==="aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="cancelled")cleanup();
  if(mode==="failed")d.reject(Error("synthetic outage"));
  else d.resolve(identity(mode==="invalid"?"owner":["student","teacher","admin"].includes(mode)?mode:"student"));
  await tick();
  const good=["student","teacher","admin"].includes(mode),snap=h.events.find(([k])=>k==="Verified")?.[1];
  assert.equal(!!snap,good);if(["invalid","failed"].includes(mode))assertCleared(p);
  if(good){assert.equal(snap.identity.role,mode);assert.equal(snap.revision,p.a.getSessionRevision());}
  const mask=source.match(/  const loggedIn = ([^;]+);/)[1];
  assert.equal(vm.runInNewContext(mask,{token:p.a.getToken(),revision:p.a.getSessionRevision(),verified:snap??null}),good);
  if(good){p.a.storeToken("next");assert.equal(vm.runInNewContext(mask,{token:p.a.getToken(),revision:p.a.getSessionRevision(),verified:snap}),false);}
  repair++;
}
{
  const source=patched[accountPath];
  assert.ok(!/registerUser|handleRegister|window\.open|getPurchaseIntent|getUserEmail|storeToken/.test(source));
  assert.ok(source.includes("{token && !loggedIn ? ("));assert.ok(source.includes("Registration and password recovery are unavailable"));
  assert.ok(!/window\.open|getPurchaseIntent/.test(patched[loginPath]));repair++;
}
// Synchronous subscriber replacement during token publication must not cache
// the previous persona against the new session.
{
  const p=await load(patched);let once=false;const unsubscribe=p.a.subscribeSessionRevision(()=>{
    if(p.a.getToken()===bearer&&!once){once=true;p.a.storeToken("replacement");}
  });
  await assert.rejects(()=>p.b.authenticateUatPersona(email,"synthetic",signin,async()=>identity("admin")),/Unable to verify/);
  unsubscribe();assert.equal(p.a.getToken(),"replacement");assert.equal(p.b.isAdmin(),false);assert.equal(p.b.getUserRole(),null);repair++;
}

// Canonical standalone identity routes must bypass the original registration
// and recovery pages. Verify the exact App source change, no other route edits.
{
  const path="src/App.tsx", before=original[path],after=patched[path];
  for(const [route,component] of [["register","Register"],["forgot-password","ForgotPassword"],["reset-password","ResetPassword"]]){
    assert.ok(before.includes('<Route path="/'+route+'" element={<'+component+' />} />'));baseline++;
    assert.ok(after.includes('<Route path="/'+route+'" element={<Navigate to="/login" replace />} />'));
    assert.ok(!after.includes('import '+component+' from'));repair++;
  }
  const routeLines=s=>s.split("\n").filter(l=>l.includes("<Route path=")&&!['/register','/forgot-password','/reset-password'].some(p=>l.includes('path="'+p+'"')));
  assert.deepEqual(routeLines(after),routeLines(before));repair++;
  const login=patched[loginPath];assert.ok(!login.includes('to="/register"'));
  assert.ok(login.includes("Use your assigned isolated UAT test account"));
  assert.ok(login.includes("Registration and password recovery are unavailable here."));repair++;
}
// Exact primary login callback rejects stale submissions and late sign-in/me;
// only the original active view may persist and navigate.
for(const mode of ["signin-unmount","me-unmount","signin-replacement","me-replacement","me-aba","duplicate","stale-token","stale-null-revision","stale-aba"]){
  const p=await load(patched),d=deferred(),calls=[];
  if(mode==="stale-aba")seed(p);
  const h=handler(patched,p,()=>{calls.push("login");return mode.startsWith("signin")?d.promise:signin();},()=>{calls.push("me");return d.promise;});
  if(mode==="stale-token")p.a.storeToken("replacement");
  if(mode==="stale-null-revision")p.a.logout();
  if(mode==="stale-aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  const run=h.run();await tick();
  if(mode.endsWith("unmount"))h.mounted.current=false;
  if(mode.endsWith("replacement"))p.a.storeToken("replacement");
  if(mode==="me-aba"){p.a.storeToken("replacement");p.a.logout();}
  if(mode==="duplicate")await h.run();
  d.resolve(mode.startsWith("signin")?{access_token:bearer}:identity("student"));await run;
  assert.equal(calls.filter(v=>v==="login").length,mode.startsWith("stale")?0:1);
  assert.equal(h.nav.length,mode==="duplicate"?1:0);
  assert.equal(p.a.getToken(),mode==="duplicate"?bearer:mode.endsWith("replacement")||mode==="stale-token"?"replacement":mode==="stale-aba"?"old-synthetic-token":null);
  if(mode.endsWith("unmount"))assert.deepEqual(h.busy,[true]);
  if(mode.startsWith("stale"))assert.deepEqual(h.busy,[]);
  repair++;
}
{
  const source=patched[loginPath],start=source.indexOf("  useEffect(() => {"),end=source.indexOf("  }, []);",start)+("  }, []);".length);
  assert.ok(start>=0&&end>start);
  const mounted={current:false};let cleanup;
  vm.runInNewContext(source.slice(start,end),{mounted,useEffect:f=>{cleanup=f();}});
  assert.equal(mounted.current,true);cleanup();assert.equal(mounted.current,false);repair++;
}

// Printable learner submission: actual callback/body parsing and shared API,
// with synthetic in-memory answers and mocked transport; no curriculum recovery.
const printPath="src/pages/PrintableUpload.tsx";
function printableEnv(src,p,code,request=p.api.apiFetch,options={}){
  const source=src[printPath],events=[],timers=[],token=p.a.getToken(),revision=p.a.getSessionRevision?.();
  const c={API_BASE:p.api.API_BASE,paperCode:code,token,revision,session:p.a.bindUatSession?.(token,revision),
    getToken:p.a.getToken,getSessionRevision:p.a.getSessionRevision,mounted:{current:true},
    metaVerified:{current:options.meta!==false},submissionClosed:{current:false},submissionInFlight:{current:false},
    submissionRound:{current:0},renderRound:0,questionCount:4,retryMode:!!options.retry,retryIndices:options.retry?[2,4]:[],
    submitBlocked:false,state:"idle",result:null,apiFetch:request,localStorage:p.storage,Date,Math,Set,
    mapStudentError:()=>({message:"Synthetic rejected",tone:"muted",blockSubmit:false}),
    resultsRef:{current:{scrollIntoView:()=>events.push(["Scroll",true])}},
    retryRef:{current:{scrollIntoView:()=>events.push(["RetryScroll",true])}},
    setTimeout:f=>timers.push(f),navigate:v=>events.push(["Navigate",v])};
  c.isLiveCurrent=()=>c.mounted.current&&c.session?.isCurrent();
  c.actionCurrent=()=>c.isLiveCurrent()&&c.renderRound===c.submissionRound.current;
  c.advanceRound=()=>{c.submissionRound.current++;events.push(["Round",c.submissionRound.current]);};
  for(const name of ["ErrorMsg","ErrorTone","State","SubmitBlocked","Result","Attempts","QuestionCount","Answers","MetaLoaded","RetryIndices","RetryAnswers","RetryMode"])
    c["set"+name]=v=>events.push([name,v]);
  const fn=name=>vm.runInNewContext(extractPlain(source,name),c);
  for(const name of ["inferPrintableSubject","getPrintableMetaEndpoint","getPrintableSubmitEndpoint"])
    c[name]=fn(name);
  c.printableSubject=c.inferPrintableSubject(code);
  if(src===original){
    c.HISTORY_KEY_PREFIX="printable_attempts_v1:";
    for(const name of ["loadHistory","saveHistory","buildBreakdown"])c[name]=fn(name);
  }else c.readPrintableGrade=fn("readPrintableGrade");
  return {c,events,timers,fn,handler:name=>vm.runInNewContext(extractHandler(source,name),c)};
}
{
  const p=await load(original);const h=printableEnv(original,p,"maths-01",async()=>({ok:true,json:async()=>({})}));
  const key="printable_attempts_v1:maths-01";
  p.storage.setItem(key,JSON.stringify([{id:"other-synthetic-user",score:3,total:4,percentage:75,timestamp:1}]));
  assert.equal(h.c.loadHistory("maths-01")[0].id,"other-synthetic-user");baseline++;
  await h.handler("submit")(["A","B","C","D"]);
  assert.equal(h.events.find(([k])=>k==="Result")[1].score,0); // Missing grade fabricated.
  assert.equal(JSON.parse(p.storage.getItem(key)).length,2);baseline++;
  assert.equal(h.c.inferPrintableSubject("comprehension-01"),"maths");baseline++;
}
{
  const p=await load(patched),h=printableEnv(patched,p,"maths-01"),s=h.c.inferPrintableSubject;
  for(const [code,expected] of [["maths-01","maths"],["VR-P1","verbal-reasoning"],["vr-01","verbal-reasoning"],["ENG-P1","english"],["comprehension-01",null],["NVR-P1",null],["",null]]){
    assert.equal(s(code),expected);repair++;
  }
  const source=patched[printPath];assert.ok(!/localStorage|loadHistory|saveHistory|AttemptHistory|This is your first attempt/.test(source));
  assert.ok(source.includes('key={JSON.stringify([revision, paperCode])}'));
  assert.ok(source.includes("if (!session.isCurrent()) return null;"));repair++;
  const grade=h.c.readPrintableGrade,answers=["A","B"];
  for(const invalid of [null,{}, {score:1},{total:2},{total:2,score:"1"},{total:2,score:3},{total:2,score:-1},{total:2,score:0.5},{total:3,score:2},{total:2,score:NaN},{total:2,score:Infinity},{total:2,total_questions:3,score:1},{total:2,score:1,correct:2}]){
    assert.equal(grade(invalid,answers),null);repair++;
  }
  for(const value of [
    {total:2,score:1},{total_questions:2,correct:1},
    {total:2,score:1,correct_answers:["A","A"]},
    {total:2,score:1,breakdown:[{correct:"false"},{correct:true}]},
    {total:2,score:1,breakdown:[{correct:true},{correct:true}]},
    {total:2,score:1,breakdown:[{correct:true,question_number:2},{correct:false,question_number:2}]},
    {total:2,score:1,breakdown:[{correct:true,user_answer:"other"},{correct:false}]},
    {total:2,score:1,breakdown:[{correct:true,is_correct:false},{correct:false}]}
  ]){
    const g=grade(value,answers);assert.equal(g.score,1);assert.equal(g.percentage,50);assert.equal(g.breakdown.length,0);repair++;
  }
  const g=grade({total:2,score:1,breakdown:[{question_number:2,is_correct:true},{question_number:4,correct:false}]},answers,[2,4]);
  assert.deepEqual(plain(g.breakdown.map(x=>[x.index,x.correct])),[[2,true],[4,false]]);repair++;
}
const printSubjects=[["maths-01","/practice/math/printable/questions/meta","/practice/math/submit","/practice/math/retry-incorrect"],
  ["VR-P1","/practice/vr/questions","/practice/vr/submit","/practice/vr/submit"],
  ["ENG-P1","/practice/english/printable/questions/meta","/practice/english/submit","/practice/english/submit"]];
for(const [code,metaPath,submitPath,retryPath] of printSubjects){
  for(const retry of [false,true]){
    const calls=[],payload=retry?["A","D"]:["A","B","C","D"],indices=retry?[2,4]:undefined;
    const p=await load(enabled,testOrigin,async(u,o)=>{
      calls.push([new URL(u).pathname,o.method,JSON.parse(o.body),new Headers(o.headers).get("Authorization")]);
      return {ok:true,json:async()=>({total:payload.length,score:1,breakdown:payload.map((_,i)=>({question_number:indices?.[i]??i+1,correct:i===0}))})};
    });
    seed(p,"student");const h=printableEnv(patched,p,code,p.api.apiFetch,{retry});
    const oldKey="printable_attempts_v1:"+code;p.storage.setItem(oldKey,"synthetic prior protected bytes");
    const submit=h.handler("submit");
    await submit(payload,indices,retry);await submit(payload,indices,retry);
    const originalBody={paper_code:code,answers:retry&&code!=="maths-01"?payload.map((a,i)=>({question_number:indices[i],student_answer:a})):payload};
    if(retry&&code==="maths-01")originalBody.incorrect_questions=indices;
    assert.deepEqual(calls,[[retry?retryPath:submitPath,"POST",originalBody,"Bearer old-synthetic-token"]]);
    // Separately execute the exact original handler against a mock; compare
    // path, method and body, not the original unsafe host.
    const oldP=await load(original),oldCalls=[];
    const oldH=printableEnv(original,oldP,code,async(u,o)=>{
      oldCalls.push([new URL(u).pathname,o.method,JSON.parse(o.body)]);
      return {ok:true,json:async()=>({total:payload.length,score:1})};
    },{retry});
    await oldH.handler("submit")(payload,indices,retry);
    assert.deepEqual(oldCalls,calls.map(c=>c.slice(0,3)));repair++;
    assert.equal(p.storage.getItem(oldKey),"synthetic prior protected bytes");
    assert.equal(h.events.filter(([k,v])=>k==="State"&&v==="success").length,1);
    assert.equal(h.events.find(([k])=>k==="Result")[1].breakdown.length,payload.length);
    assert.equal(h.c.submissionClosed.current,true);repair++;
  }
  for(const mode of ["success","locked","invalid-count","missing-count","late-response","late-body","cancelled","anonymous","stale-anonymous"]){
    const calls=[],d=deferred();
    const p=await load(enabled,testOrigin,async(u,o)=>{
      calls.push([new URL(u).pathname,new URL(u).search,new Headers(o.headers).get("Authorization")]);
      if(mode==="late-response")return d.promise;
      return {ok:mode!=="locked",json:()=>mode==="late-body"||mode==="cancelled"?d.promise:Promise.resolve(mode==="invalid-count"?{question_count:-1}:mode==="missing-count"?{}:{question_count:4})};
    });
    if(!mode.includes("anonymous"))seed(p,"student");
    const h=printableEnv(patched,p,code,p.api.apiFetch,{meta:false});
    if(mode==="stale-anonymous")p.a.storeToken("replacement");
    let cleanup;h.c.useEffect=f=>{cleanup=f();};
    const source=patched[printPath],start=source.indexOf("  useEffect(() => {"),end=source.indexOf(");",source.indexOf("  }, [paperCode, printableSubject, token, revision, navigate]",start))+2;
    assert.ok(start>=0&&end>start);vm.runInNewContext(stripTypeScriptTypes(source.slice(start,end)),h.c);await tick();
    if(mode.startsWith("late"))p.a.storeToken("replacement");
    if(mode==="cancelled")cleanup();
    d.resolve(mode==="late-response"?{ok:true,json:async()=>({question_count:4})}:{question_count:4});await tick();
    assert.equal(calls.length,mode.includes("anonymous")?0:1);
    if(calls.length)assert.deepEqual(calls[0],[metaPath,"?paper_code="+encodeURIComponent(code),"Bearer old-synthetic-token"]);
    assert.equal(h.c.metaVerified.current,mode==="success");
    assert.equal(h.events.filter(([k,v])=>k==="QuestionCount"&&v===4).length,mode==="success"?1:0);
    if(["locked","invalid-count","missing-count"].includes(mode))assert.ok(h.events.some(([k,v])=>k==="SubmitBlocked"&&v));
    if(mode.includes("anonymous"))assert.deepEqual(h.events.filter(([k])=>k==="Navigate").map(([,v])=>v),mode==="anonymous"?["/login"]:[]);
    repair++;
  }
}
// Async grade must not escape the initiating paper/session, and invalid or
// ambiguous results lock the UI instead of resubmitting an attempt.
for(const mode of ["duplicate","late-response","late-body","late-error","late-aba","unmount","error","missing-grade","no-breakdown","reject","unverified-meta","stale","stale-round","invalid-answer","invalid-count","wrong-retry","unknown-paper"]){
  const calls=[],d=deferred();
  const p=await load(enabled,testOrigin,async(u,o)=>{
    calls.push(u);
    if(mode==="late-response")return d.promise;
    if(mode==="reject")throw Error("synthetic transport loss");
    return {ok:!["error","late-error"].includes(mode),json:()=>["duplicate","late-body","late-error","late-aba","unmount"].includes(mode)?d.promise:Promise.resolve(mode==="missing-grade"?{}:{total:4,score:1})};
  });
  seed(p,"student");const h=printableEnv(patched,p,mode==="unknown-paper"?"comprehension-01":"maths-01",p.api.apiFetch,{meta:mode!=="unverified-meta"});
  if(mode==="stale")p.a.storeToken("replacement");
  if(mode==="stale-round")h.c.submissionRound.current++;
  const submit=h.handler("submit"),payload=mode==="invalid-answer"?["A","","C","D"]:mode==="invalid-count"?["A"]:["A","B","C","D"];
  const run=submit(payload,mode==="wrong-retry"?[2,4]:undefined,mode==="wrong-retry");await tick();
  if(mode==="duplicate")await submit(payload);
  if(mode==="late-response"||mode==="late-body"||mode==="late-error")p.a.storeToken("replacement");
  if(mode==="late-aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="unmount")h.c.mounted.current=false;
  d.resolve(mode==="late-response"?{ok:true,json:async()=>({total:4,score:1})}:{total:4,score:1});await run;
  const noCall=["unverified-meta","stale","stale-round","invalid-answer","invalid-count","wrong-retry","unknown-paper"].includes(mode);
  assert.equal(calls.length,noCall?0:1);
  const successful=["duplicate","no-breakdown"].includes(mode);
  assert.equal(h.events.filter(([k,v])=>k==="State"&&v==="success").length,successful?1:0);
  assert.equal(h.events.filter(([k])=>k==="Result").length,successful?1:0);
  if(["error","missing-grade","reject"].includes(mode))assert.ok(h.events.some(([k,v])=>k==="SubmitBlocked"&&v));
  if(!noCall){await submit(payload);assert.equal(calls.length,1);}
  repair++;
}
for(const mode of ["confirmed-reset","confirmed-retry","no-breakdown","stale","inflight"]){
  const p=await load(patched);seed(p);const h=printableEnv(patched,p,"maths-01");
  h.c.state="success";h.c.result={total:4,score:3,percentage:75,breakdown:mode==="no-breakdown"?[]:[{index:2,correct:false}]};
  h.c.submissionClosed.current=true;
  if(mode==="stale")p.a.logout();
  if(mode==="inflight")h.c.submissionInFlight.current=true;
  h.handler(mode==="confirmed-reset"?"handleReset":"handleRetryStart")();
  const opened=["confirmed-reset","confirmed-retry"].includes(mode);
  assert.equal(h.c.submissionClosed.current,!opened);
  assert.equal(h.c.submissionRound.current,opened?1:0);
  if(opened)assert.equal(h.c.actionCurrent(),false);
  repair++;
}

// Alternate dashboard routes: exact source effects and parsers, real
// session/auth/API modules, synthetic fetch only. No actual user records.
const insightPath="src/pages/DashboardInsights.tsx",modulesPath="src/pages/MyModules.tsx";
const moduleMapSource=patched["src/hooks/useDashboardData.ts"].match(/export const MODULE_API_KEY: Record<string, string> = (\{[\s\S]*?\});/)[1];
const verifiedModuleMap=vm.runInNewContext("("+moduleMapSource+")");
function dashboardExtraEnv(src,p,path,rawFetch){
  const source=src[path],events=[],token=p.a.getToken(),revision=p.a.getSessionRevision?.();
  let cleanup;
  const c={API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,fetchMe:p.api.fetchMe,fetch:rawFetch??(()=>assert.fail("raw fetch")),
    token,revision,session:p.a.bindUatSession?.(token,revision),getToken:p.a.getToken,getSessionRevision:p.a.getSessionRevision,
    verifyUatSessionIdentity:p.b.verifyUatSessionIdentity,MODULE_API_KEY:verifiedModuleMap,Date,
    useEffect:f=>{cleanup=f();},navigate:v=>events.push(["Navigate",v]),loggedIn:true,
    setData:v=>events.push(["Data",v]),setLoading:v=>events.push(["Loading",v]),
    setGrants:v=>events.push(["Grants",v]),setHasRecommendations:v=>events.push(["Recommend",v])};
  const fn=name=>vm.runInNewContext(extractPlain(source,name),c);
  if(src!==original){
    for(const name of path===insightPath?["readInsightPercentage","readInsightText","readInsightRows","readInsightsData"]:["readModuleGrants"])c[name]=fn(name);
  }
  const run=()=>{
    const start=source.indexOf("  useEffect(() => {"),end=source.indexOf(");",source.indexOf(src===original?"  }, []":"  }, [token, revision, navigate]",start))+2;
    assert.ok(start>=0&&end>start);
    vm.runInNewContext(stripTypeScriptTypes(source.slice(start,end)),c);
  };
  return {c,events,fn,run,cancel:()=>cleanup?.()};
}
// Existing defects reproduced in original exact callbacks.
{
  const p=await load(original);seed(p);const d=deferred(),h=dashboardExtraEnv(original,p,insightPath,()=>d.promise);
  h.run();p.a.storeToken("replacement");d.resolve({ok:true,json:async()=>({tests_taken:7})});await tick();await tick();
  assert.equal(h.events.find(([k])=>k==="Data")[1].tests_taken,7);baseline++;
  const bad=dashboardExtraEnv(original,p,insightPath,async()=>({ok:false}));bad.run();await tick();await tick();
  assert.deepEqual(plain(bad.events.find(([k])=>k==="Data")[1]),{});baseline++;
  assert.equal(h.fn("recHref")({href:"https://other.example.invalid/misdirect"}),"https://other.example.invalid/misdirect");baseline++;
  assert.ok(h.fn("recHref")({paper_code:"SYNTHETIC"}).includes("?paper="));baseline++;
}
{
  const p=await load(original);seed(p);const d=deferred(),h=dashboardExtraEnv(original,p,modulesPath,()=>d.promise);
  h.run();p.a.storeToken("replacement");d.resolve({ok:true,json:async()=>({recommended_words:["synthetic"]})});await tick();await tick();
  assert.equal(h.events.find(([k])=>k==="Recommend")[1],true);baseline++;
  const getAccess=vm.runInNewContext(extractHandler(original[modulesPath],"getAccess"),h.c);
  assert.equal(getAccess(0),"full");assert.equal(getAccess(2),"full");assert.equal(getAccess(3),"preview");baseline++;
  assert.ok(original[modulesPath].includes("mockProgress.find"));baseline++;
}
// Strict optional evidence: unknown is never zero, and untrusted href is not
// passed into the parsed recommendation or the JSX router.
{
  const p=await load(patched),h=dashboardExtraEnv(patched,p,insightPath),parse=h.c.readInsightsData;
  for(const raw of [null,[],{}, {tests_taken:"0"}, {tests_taken:-1},{tests_taken:0.5},{tests_taken:0,recent_attempts:[{paper_code:"x"}]}, {tests_taken:0,average_score:80}, {tests_taken:0,weak_areas:[{score:20}]},
    {average_score:NaN},{average_score:101},{best_score:-1},{recent_attempts:"bad"},{recent_attempts:[null]},
    {weak_areas:[{}]},{recent_attempts:[{percentage:Infinity}]},{recent_attempts:[{score:3,attempted_at:"invalid"}]},
    {recommended_action:[]},{recommended_action:{href:"https://other.example.invalid"}}]){
    assert.equal(parse(raw),null);repair++;
  }
  const j=parse({tests_taken:0,recent_attempts:[],average_score:null,best_score:null});
  assert.equal(j.tests_taken,0);assert.equal(j.recent_attempts.length,0);assert.equal(j.average_score,undefined);repair++;
  const q=parse({average_score:66,best_score:80,recent_attempts:[{paper_code:"synthetic",percentage:66,attempted_at:"2026-12-29"}],
    weak_areas:[{mock_name:"synthetic",score:44}],recommended_action:{label:"Synthetic recommendation",href:"https://other.example.invalid"}});
  assert.equal(q.tests_taken,undefined);assert.equal(q.average_score,66);assert.equal(q.weak_areas[0].score,44);
  assert.equal(q.recommended_action.href,undefined);assert.equal(q.recommended_action.label,"Synthetic recommendation");repair++;
  const src=patched[insightPath];
  assert.ok(!/\bfetch\(|recHref|to=\{.*paper=/.test(src));
  assert.ok(src.includes('if (!session.isCurrent()) return null;'));
  assert.ok(src.includes('data?.tests_taken === 0 && data?.recent_attempts?.length === 0'));
  assert.ok(src.includes('!loading && !data'));assert.ok(src.includes('taken ?? "—"'));
  assert.ok(src.includes('<Link to="/mock-exams">'));repair++;
}
// Canonical grant mapping from the inspected dashboard hook. Exact explicit
// booleans only, no admin override, no inferred purchase or other app grants.
{
  const p=await load(patched),h=dashboardExtraEnv(patched,p,modulesPath),parse=h.c.readModuleGrants;
  for(const raw of [null,{},[],{modules:[]},{modules:{spelling:{unlocked:"true"}}},{modules:{unrelated:{unlocked:true}}},
    {modules:{maths:{unlocked:true},math:{unlocked:false}}},{modules:{maths:{unlocked:false},math:{unlocked:true}}},
    {modules:{spelling:{attempts:10,completed_lessons:3}}}]){
    assert.equal(parse(raw),null);repair++;
  }
  for(const [slug,key] of Object.entries(verifiedModuleMap)){
    const g=parse({modules:{[key]:{unlocked:true,completed_lessons:1,total_lessons:4,completion_percent:25}}});
    assert.deepEqual(Object.keys(g),[slug]);assert.deepEqual(plain(g[slug]),{unlocked:true,progress:{completed:1,total:4,percentage:25}});repair++;
  }
  assert.equal(parse({modules:{math:{unlocked:true}}}).mathsprint.unlocked,true);repair++;
  assert.equal(parse({modules:{spelling:{unlocked:false,completed_lessons:1,total_lessons:4}}}).spellingsprint.progress,undefined);repair++;
  for(const row of [{unlocked:true},{unlocked:true,completed_lessons:-1,total_lessons:4},{unlocked:true,completed_lessons:5,total_lessons:4},
    {unlocked:true,completed_lessons:0,total_lessons:0},{unlocked:true,completed_lessons:1.5,total_lessons:4}]){
    assert.deepEqual(plain(parse({modules:{spelling:row}}).spellingsprint),{unlocked:true});repair++;
  }
  const inconsistent=parse({modules:{spelling:{unlocked:true,completed_lessons:1,total_lessons:4,completion_percent:90}}});
  assert.deepEqual(plain(inconsistent.spellingsprint),{unlocked:true,progress:{completed:1,total:4}});repair++;
  const src=patched[modulesPath];
  assert.ok(!/\bfetch\(|mockProgress|index < 3|to="\/pricing"|Purchased|isAdmin/.test(src));
  assert.ok(src.includes('if (!session.isCurrent()) return null;'));
  assert.ok(src.includes('const access = grant?.unlocked === true;'));
  assert.ok(src.includes('confirmed.spellingsprint?.unlocked !== true'));
  assert.ok(src.includes('Progress not reported.'));repair++;
}
// Run actual session-bound useEffects with the existing isolated API mock.
for(const route of [insightPath,modulesPath]){
  const isModules=route===modulesPath,endpoint=isModules?"/dashboard":"/dashboard/insights";
  for(const mode of ["student","teacher","admin","anonymous","stale-anonymous","disabled","invalid-identity","me-error","me-late-response","me-late-body",
    "data-error","data-invalid","data-late-response","data-late-body","data-aba","cancelled","transport-error"]){
    const d=deferred(),calls=[],payload=isModules?{modules:{spelling:{unlocked:false},math:{unlocked:true}}}:{tests_taken:0,recent_attempts:[]};
    const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
      const path=new URL(u).pathname;calls.push(path);
      assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
      if(path==="/me"){
        if(mode==="me-late-response")return d.promise;
        return {ok:mode!=="me-error",json:()=>mode==="me-late-body"?d.promise:Promise.resolve(identity(mode==="invalid-identity"?"owner":["student","teacher","admin"].includes(mode)?mode:"student"))};
      }
      assert.equal(path,endpoint);
      if(mode==="transport-error")throw Error("synthetic transport loss");
      if(mode==="data-late-response")return d.promise;
      return {ok:mode!=="data-error",json:()=>["data-late-body","data-aba","cancelled"].includes(mode)?d.promise:Promise.resolve(mode==="data-invalid"?{}:payload)};
    });
    if(!mode.includes("anonymous"))seed(p,"student");
    const h=dashboardExtraEnv(patched,p,route);
    if(mode==="stale-anonymous")p.a.storeToken("replacement");
    h.run();await tick();
    if(mode.includes("late"))p.a.storeToken("replacement");
    if(mode==="data-aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
    if(mode==="cancelled")h.cancel();
    d.resolve(mode==="me-late-response"?{ok:true,json:async()=>identity("student")}:mode==="me-late-body"?identity("student"):mode==="data-late-response"?{ok:true,json:async()=>payload}:payload);
    await tick();await tick();
    const noCall=["anonymous","stale-anonymous","disabled"].includes(mode);
    const onlyMe=["invalid-identity","me-error","me-late-response","me-late-body"].includes(mode);
    assert.deepEqual(calls,noCall?[]:onlyMe?["/me"]:["/me",endpoint]);
    const success=["student","teacher","admin"].includes(mode),key=isModules?"Grants":"Data";
    assert.equal(h.events.filter(([k,v])=>k===key&&v!=null).length,success?1:0);
    if(mode.includes("anonymous"))assert.deepEqual(h.events.filter(([k])=>k==="Navigate").map(([,v])=>v),mode==="anonymous"?["/login"]:[]);
    assert.equal(h.events.filter(([k])=>k==="Recommend").length,0);
    repair++;
  }
}
// Only a current spelling grant can trigger existing spelling dashboard;
// late responses may not publish recommendations for a replacement account.
for(const mode of ["success","locked","unknown","empty","bad-shape","invalid-word","response-late","body-late","cancelled","error","transport"]){
  const d=deferred(),calls=[];
  const data={modules:{spelling:{unlocked:mode==="locked"?false:mode==="unknown"?undefined:true},math:{unlocked:true}}};
  const p=await load(enabled,testOrigin,async(u,o)=>{
    const path=new URL(u).pathname;calls.push(path);
    assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    if(path==="/me")return {ok:true,json:async()=>identity("admin")};
    if(path==="/dashboard")return {ok:true,json:async()=>data};
    assert.equal(path,"/practice/spelling/dashboard");
    if(mode==="transport")throw Error("synthetic");
    if(mode==="response-late")return d.promise;
    return {ok:mode!=="error",json:()=>["body-late","cancelled"].includes(mode)?d.promise:Promise.resolve({recommended_words:mode==="empty"?[]:mode==="bad-shape"?"synthetic":mode==="invalid-word"?[{},"synthetic",{word:" "}]:[{word:"synthetic"}]})};
  });
  seed(p,"admin");const h=dashboardExtraEnv(patched,p,modulesPath);h.run();await tick();
  if(mode.endsWith("late"))p.a.storeToken("replacement");
  if(mode==="cancelled")h.cancel();
  d.resolve(mode==="response-late"?{ok:true,json:async()=>({recommended_words:[{word:"synthetic"}]})}:{recommended_words:[{word:"synthetic"}]});
  await tick();await tick();
  assert.deepEqual(calls,["locked","unknown"].includes(mode)?["/me","/dashboard"]:["/me","/dashboard","/practice/spelling/dashboard"]);
  assert.equal(h.events.filter(([k,v])=>k==="Recommend"&&v).length,mode==="success"?1:0);repair++;
}

// Maths mock catalogue and attempt isolation: actual original + staged callbacks,
// source-observed endpoint and fields, synthetic data only. No real API calls.
const mockPath="src/pages/MathsMockTest.tsx", catalogPath="src/pages/MockExams.tsx";
const paper="synthetic-paper", otherPaper="other-synthetic-paper";
const mockRow={test_id:paper,paper_name:"Synthetic maths paper",is_unlocked:true,access:"full",subject:"maths"};
const mockQs=[{question_id:"q1",stem:"Synthetic question 1",options:["a","b"],correct_option:"B"},
  {question_id:"q2",stem:"Synthetic question 2",options:["c","d"],correct_option:"A"}];
const startPayload=(mode="full")=>({test_id:paper,access_mode:mode,questions:mockQs,preview_question_limit:2});
function runMockEffect(source,c,dependency){
  const start=source.indexOf("  useEffect(() => {"),end=source.indexOf(");",source.indexOf(dependency,start))+2;
  assert.ok(start>=0&&end>start,"exact mock effect");
  vm.runInNewContext(stripTypeScriptTypes(source.slice(start,end)),c);
}
{
  // Original shared localStorage keys used in both pages, including answers.
  const p=await load(original);seed(p,"student");
  const saved={test_id:paper,test_name:"Previous synthetic account",current_question_index:1,selected_answers:{q2:"A"}};
  p.storage.setItem("math_test_session",JSON.stringify(saved));
  for(const path of [mockPath,catalogPath]){
    const get=vm.runInNewContext(extractPlain(original[path],"loadSession"),{localStorage:p.storage,SESSION_KEY:"math_test_session"});
    assert.deepEqual(plain(get()),saved);baseline++;
  }
  const events=[],urls=[];
  const oldMock={getToken:p.a.getToken,API_BASE:"https://synthetic.invalid",testId:null,requestedMode:"full",
    buildStartUrl:id=>"/start?test_id="+id,resumeApplied:{current:false},
    loadSession:()=>saved,fetch:async(url)=>{urls.push(url);return {ok:true,json:async()=>url.endsWith("/tests")?[mockRow]:{questions:mockQs,access_mode:"denied"}}},
    useEffect:f=>f(),console:{log:()=>{}},
    setActiveTestId:v=>events.push(["id",v]),setServerAccessMode:v=>events.push(["mode",v]),
    setPreviewQuestionLimit:()=>{},setQuestions:v=>events.push(["questions",v]),setAnswers:v=>events.push(["answers",v]),
    setCurrentIdx:v=>events.push(["idx",v]),setError:v=>events.push(["error",v]),setLoading:()=>{}};
  runMockEffect(original[mockPath],oldMock,"  }, [testId, requestedMode]");
  await tick();await tick();
  assert.ok(urls[1].endsWith(paper));assert.equal(events.find(([key])=>key==="id")[1],paper);baseline++;
  assert.equal(events.find(([key])=>key==="mode")[1],"full");baseline++;
  assert.deepEqual(plain(events.find(([key])=>key==="answers")[1]),saved.selected_answers);baseline++;
  const result=[],calls=[];
  const ctx={questions:mockQs,answers:{q1:"B"},activeTestId:paper,testId:paper,totalQ:2,getToken:p.a.getToken,
    API_BASE:"https://synthetic.invalid",fetch:async()=>{calls.push(1);throw Error("synthetic transport loss");},
    clearSession:()=>p.storage.removeItem("math_test_session"),setSubmitting:()=>{},setError:()=>{},setResult:v=>result.push(v)};
  const submit=vm.runInNewContext(extractHandler(original[mockPath],"handleSubmit"),ctx);
  await Promise.all([submit(),submit()]);
  assert.equal(calls.length,2);baseline++;
  assert.deepEqual(plain(result),[{score:1,total:2},{score:1,total:2}]);baseline++;
  assert.equal(p.storage.getItem("math_test_session"),null);baseline++;
}
function mockParsers(){
  const parserContext={OPTION_LETTERS:["A","B","C","D","E"]};
  const get=(source,name)=>vm.runInNewContext(extractPlain(source,name),parserContext);
  const parseCatalog=get(patched[catalogPath].replace("export function readMathMockCatalog","function readMathMockCatalog"),"readMathMockCatalog");
  const parseStart=get(patched[mockPath],"readMathMockStart"),parseGrade=get(patched[mockPath],"readMathMockGrade");
  return {parseCatalog,parseStart,parseGrade};
}
const {parseCatalog,parseStart,parseGrade}=mockParsers();
{
  for(const raw of [null,{}, {tests:null},[null],[{}],[{...mockRow,test_id:" "}],[{...mockRow,paper_name:null}],
    [mockRow,mockRow],[{...mockRow,subject:"spelling"}],[{...mockRow,subject:3}],[{...mockRow,test_id:" x"}]]){
    assert.equal(parseCatalog(raw),null);repair++;
  }
  assert.deepEqual(plain(parseCatalog({tests:[]})),[]);repair++;
  assert.equal(parseCatalog({tests:[mockRow]})[0].full,true);repair++;
  for(const row of [{...mockRow,is_unlocked:false},{...mockRow,access:"locked"},
    {...mockRow,is_unlocked:undefined,access:undefined},{...mockRow,is_unlocked:"true",access:"full"},
    {...mockRow,is_unlocked:true,access:"preview"}]){
    assert.equal(parseCatalog([row])[0].full,false);repair++;
  }
  assert.equal(parseCatalog([{...mockRow,access:undefined}])[0].full,true);repair++;
  assert.equal(parseCatalog([{...mockRow,is_unlocked:undefined}])[0].full,true);repair++;
  assert.equal(parseCatalog([{...mockRow,is_unlocked:false,access:"locked",is_completed:true}])[0].completed,undefined);repair++;
  for(const raw of [null,{}, {...startPayload(),test_id:otherPaper},{...startPayload(),access_mode:"denied"},
    {...startPayload(),access_mode:undefined},{...startPayload(),questions:[]},{...startPayload(),questions:[mockQs[0],mockQs[0]]},
    ...[{question_id:" "},{question_id:" q"},{options:["a",""]},{options:["a"]},{options:["a","b","c","d","e","f"]},
       {options:[1,2]},{correct_option:"C"},{stem:" "},{question_id:7}].map(m=>({...startPayload(),questions:[{...mockQs[0],...m}]}))]){
    assert.equal(parseStart(raw,paper,"full"),null);repair++;
  }
  assert.deepEqual(plain(parseStart(startPayload(),paper,"full")),mockQs);repair++;
  for(const limit of [undefined,0,-1,1,1.5,"2"]){
    assert.equal(parseStart({...startPayload("preview"),preview_question_limit:limit},paper,"preview"),null);repair++;
  }
  const preview=parseStart(startPayload("preview"),paper,"preview");
  assert.equal(preview.length,2);assert.equal(preview[0].correct_option,undefined);repair++;
  assert.equal(parseStart(startPayload(),paper,"preview"),null);repair++;
  for(const value of [null,{}, {score:0}, {score:"1",total:2},{score:1,total:"2"},{score:3,total:2},
    {score:-1,total:2},{score:0.5,total:2},{score:1,total:3},{score:1,total:0}]){
    assert.equal(parseGrade(value,2),null);repair++;
  }
  for(const score of [0,1,2]){assert.deepEqual(plain(parseGrade({score,total:2},2)),{score,total:2});repair++;}
}
function mockEnv(p,path,opts={}){
  const source=patched[path],events=[],token=p.a.getToken(),revision=p.a.getSessionRevision();
  let cleanup;
  const mounted={current:false},session=p.a.bindUatSession(token,revision),ready={current:null};
  const c={API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,fetchMe:p.api.fetchMe,verifyUatSessionIdentity:p.b.verifyUatSessionIdentity,
    token,revision,session,getToken:p.a.getToken,getSessionRevision:p.a.getSessionRevision,
    mounted,live:()=>mounted.current&&session.isCurrent(),ready,claimed:{current:false},confirmed:{current:false},retryClaimed:{current:false},
    testId:opts.testId===undefined?paper:opts.testId,mode:opts.mode===undefined?"full":opts.mode,
    requestedMode:opts.mode==="preview"?"preview":"full",isPreviewExperience:opts.mode==="preview",
    readMathMockCatalog:parseCatalog,readMathMockStart:parseStart,readMathMockGrade:parseGrade,OPTION_LETTERS:["A","B","C","D","E"],
    useEffect:f=>{cleanup=f()},navigate:v=>events.push(["Navigate",v]),onRetry:()=>events.push(["Retry",true]),
    setMathTests:v=>events.push(["Catalogue",v]),setMathLoading:v=>events.push(["CatalogueLoading",v]),
    setQuestions:v=>{events.push(["Questions",v]);c.questions=v;c.totalQ=v.length;c.currentQ=v[0];},
    setTestName:v=>events.push(["Name",v]),setError:v=>events.push(["Error",v]),setLoading:v=>events.push(["Loading",v]),
    setSubmitting:v=>events.push(["Submitting",v]),setResult:v=>events.push(["Result",v]),
    setAnswers:f=>{c.answers=f(c.answers);c.answeredCount=Object.keys(c.answers).length;},
    setCurrentIdx:v=>events.push(["Index",v]),questions:[],answers:{},totalQ:0,answeredCount:0};
  if(path===mockPath){
    for(const name of ["live","active"]){
      const expression=source.match(new RegExp("^  const "+name+" = (.+);$","m"))?.[1];
      assert.ok(expression,name);c[name]=vm.runInNewContext(expression,c);
    }
  }
  const fn=name=>vm.runInNewContext(extractHandler(source,name),c);
  return {c,events,run:()=>runMockEffect(source,c,path===mockPath?"  }, [token, revision, testId, mode, navigate]":"  }, [token, revision]"),
    cancel:()=>cleanup?.(),submit:()=>fn("handleSubmit")(),retry:()=>fn("handleRetry")(),
    choose:v=>fn("selectOption")(v),move:v=>fn("moveTo")(v)};
}
for(const mode of ["student","teacher","admin","anonymous","stale-anonymous","disabled","invalid-identity","me-error","me-late",
  "catalogue-response-late","catalogue-body-late","catalogue-aba","catalogue-error","malformed","empty","cancelled","transport"]){
  const d=deferred(),calls=[];
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async (u,o)=>{
    const path=new URL(u).pathname;calls.push(path);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    if(path==="/me")return {ok:mode!=="me-error",json:()=>mode==="me-late"?d.promise:Promise.resolve(identity(mode==="invalid-identity"?"owner":["student","teacher","admin"].includes(mode)?mode:"student"))};
    assert.equal(path,"/practice/math/tests");
    if(mode==="transport")throw Error("synthetic outage");
    if(mode==="catalogue-response-late")return d.promise;
    return {ok:mode!=="catalogue-error",json:()=>["catalogue-body-late","catalogue-aba","cancelled"].includes(mode)?d.promise:
      Promise.resolve(mode==="malformed"?{}:mode==="empty"?[]:[mockRow])};
  });
  p.storage.setItem("math_test_session","previous synthetic legacy bytes");
  if(!mode.includes("anonymous"))seed(p,"student");
  const h=mockEnv(p,catalogPath);if(mode==="stale-anonymous")p.a.storeToken("replacement");
  h.run();await tick();
  if(mode.endsWith("late"))p.a.storeToken("replacement");
  if(mode==="catalogue-aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="cancelled")h.cancel();
  d.resolve(mode==="me-late"?identity("student"):mode==="catalogue-response-late"?{ok:true,json:async()=>[mockRow]}:[mockRow]);
  await tick();await tick();
  const count=h.events.filter(([k])=>k==="Catalogue").length;
  assert.equal(count,["student","teacher","admin","empty"].includes(mode)?1:0,mode);
  const noCall=["anonymous","stale-anonymous","disabled"].includes(mode),onlyMe=["invalid-identity","me-error","me-late"].includes(mode);
  assert.deepEqual(calls,noCall?[]:onlyMe?["/me"]:["/me","/practice/math/tests"],mode);
  assert.equal(p.storage.getItem("math_test_session"),"previous synthetic legacy bytes");repair++;
}
for(const mode of ["full","preview","anonymous","stale-anonymous","disabled","missing-id","invalid-mode","invalid-identity","me-error",
  "me-late","catalogue-late","catalogue-body-late","catalogue-error","missing-paper","duplicate-paper","locked",
  "start-response-late","start-body-late","start-aba","cancelled","start-403","start-error","start-transport","wrong-paper","wrong-mode","bad-questions",
  "oversized-preview"]){
  const d=deferred(),calls=[];
  const requestedMode=["preview","oversized-preview"].includes(mode)?"preview":"full";
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
    const url=new URL(u),path=url.pathname;calls.push(path);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    if(path==="/me")return {ok:mode!=="me-error",json:()=>mode==="me-late"?d.promise:Promise.resolve(identity(mode==="invalid-identity"?"owner":"student"))};
    if(path==="/practice/math/tests"){
      if(mode==="catalogue-late")return d.promise;
      return {ok:mode!=="catalogue-error",json:()=>mode==="catalogue-body-late"?d.promise:Promise.resolve(
        mode==="missing-paper"?[{...mockRow,test_id:otherPaper}]:mode==="duplicate-paper"?[mockRow,mockRow]:
        mode==="locked"?[{...mockRow,is_unlocked:false,access:"locked"}]:[mockRow])};
    }
    assert.equal(path,requestedMode==="full"?"/practice/math/test/start":"/practice/math/test/preview/start");
    assert.equal(url.searchParams.get("test_id"),paper);
    if(requestedMode==="full")assert.equal(url.searchParams.get("mode"),"full");
    if(mode==="start-transport")throw Error("synthetic");
    if(mode==="start-response-late")return d.promise;
    const payload={...startPayload(requestedMode),
      ...(mode==="wrong-paper"?{test_id:otherPaper}:mode==="wrong-mode"?{access_mode:"denied"}:
       mode==="bad-questions"?{questions:[]}:mode==="oversized-preview"?{preview_question_limit:1}:{})};
    return {ok:!["start-error","start-403"].includes(mode),status:mode==="start-403"?403:200,
      json:()=>["start-body-late","start-aba","cancelled"].includes(mode)?d.promise:Promise.resolve(payload)};
  });
  p.storage.setItem("math_test_session","previous synthetic legacy bytes");
  if(!mode.includes("anonymous"))seed(p,"student");
  const h=mockEnv(p,mockPath,{testId:mode==="missing-id"?null:paper,mode:mode==="invalid-mode"?"other":requestedMode});
  if(mode==="stale-anonymous")p.a.storeToken("replacement");
  h.run();await tick();
  if(mode.endsWith("late"))p.a.storeToken("replacement");
  if(mode==="start-aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="cancelled")h.cancel();
  d.resolve(mode==="me-late"?identity("student"):mode==="catalogue-late"?{ok:true,json:async()=>[mockRow]}:
    mode==="catalogue-body-late"?[mockRow]:mode==="start-response-late"?{ok:true,json:async()=>startPayload(requestedMode)}:startPayload(requestedMode));
  await tick();await tick();
  const success=["full","preview"].includes(mode);
  assert.equal(h.events.filter(([k])=>k==="Questions").length,success?1:0,mode);
  const noCall=["anonymous","stale-anonymous","disabled","missing-id","invalid-mode"].includes(mode),onlyMe=["invalid-identity","me-error","me-late"].includes(mode);
  const onlyCatalogue=["catalogue-late","catalogue-body-late","catalogue-error","missing-paper","duplicate-paper","locked"].includes(mode);
  assert.deepEqual(calls,noCall?[]:onlyMe?["/me"]:onlyCatalogue?["/me","/practice/math/tests"]:
    ["/me","/practice/math/tests",requestedMode==="full"?"/practice/math/test/start":"/practice/math/test/preview/start"],mode);
  assert.equal(p.storage.getItem("math_test_session"),"previous synthetic legacy bytes");repair++;
}
for(const mode of ["success","server-zero","preview","empty","invalid-answer","stale","aba","unmounted","response-late","body-late","response-error","transport","malformed","wrong-total"]){
  const d=deferred(),calls=[];
  const p=await load(enabled,testOrigin,async(u,o)=>{
    const url=new URL(u);calls.push({path:url.pathname,method:o.method,body:JSON.parse(o.body),auth:new Headers(o.headers).get("Authorization")});
    if(mode==="transport")throw Error("synthetic outage");
    if(mode==="response-late")return d.promise;
    return {ok:mode!=="response-error",json:()=>mode==="body-late"?d.promise:Promise.resolve(
      mode==="malformed"?{}:mode==="wrong-total"?{score:1,total:3}:{score:mode==="server-zero"?0:1,total:2})};
  });
  seed(p,"student");p.storage.setItem("math_test_session","previous synthetic legacy bytes");
  const h=mockEnv(p,mockPath,{mode:mode==="preview"?"preview":"full"}),c=h.c;
  c.mounted.current=true;c.questions=mockQs;c.ready.current=mockQs;c.currentQ=mockQs[0];c.totalQ=2;
  h.choose("Z");assert.equal(c.answeredCount,0);
  h.move(-1);h.move(2);h.move(1);assert.deepEqual(h.events.filter(([k])=>k==="Index").map(([,v])=>v),[1]);
  if(mode!=="empty"){h.choose("B");assert.equal(c.answers.q1,"B");}
  if(mode==="invalid-answer")c.answers.q1="Z";
  if(mode==="stale")p.a.storeToken("replacement");
  if(mode==="aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="unmounted")c.mounted.current=false;
  const send=h.submit();const duplicate=h.submit();await tick();
  if(mode.endsWith("late"))p.a.storeToken("replacement");
  d.resolve(mode==="response-late"?{ok:true,json:async()=>({score:1,total:2})}:{score:1,total:2});
  await Promise.all([send,duplicate]);await h.submit();
  const noSend=["preview","empty","invalid-answer","stale","aba","unmounted"].includes(mode);
  assert.equal(calls.length,noSend?0:1,mode);
  if(!noSend)assert.deepEqual(plain(calls[0]),{path:"/practice/math/test/submit",method:"POST",
    body:{test_id:paper,answers:[{question_id:"q1",selected_option:"B",correct_option:"B"},{question_id:"q2",selected_option:"",correct_option:"A"}]},auth:"Bearer old-synthetic-token"});
  const success=["success","server-zero"].includes(mode);
  assert.equal(h.events.filter(([k])=>k==="Result").length,success?1:0,mode);
  if(success)assert.equal(h.events.find(([k])=>k==="Result")[1].score,mode==="server-zero"?0:1);
  h.retry();h.retry();assert.equal(h.events.filter(([k])=>k==="Retry").length,success?1:0);
  assert.equal(p.storage.getItem("math_test_session"),"previous synthetic legacy bytes");repair++;
}
{
  for(const path of [mockPath,catalogPath]){
    const src=patched[path];
    assert.ok(!/\bfetch\(|localStorage\.|FALLBACK_MATH_TESTS|hasTestAccess\(|isAdmin\(|gumroad\.com|buyUrl/.test(src));
    assert.ok(src.includes("session.isCurrent()"));repair++;
  }
  assert.ok(patched[mockPath].includes("JSON.stringify([revision, testId, mode])"));
  assert.ok(patched[mockPath].includes("<MathsMockTestContent key={attempt}"));
  assert.ok(patched[mockPath].includes("if (live()) setError(\"Submission or grade unconfirmed."));
  assert.ok(patched[catalogPath].includes("mathTests === null"));repair++;
}
// Module detail: exact source course parser, mastery helper and effect, pinned
// existing subject endpoints; no real user, curriculum or network.
const detailPath="src/pages/ModuleDetail.tsx", cardPath="src/components/practice/ApiLessonCard.tsx";
const compContext=vm.createContext({});
const compModule=new vm.SourceTextModule(stripTypeScriptTypes(patched["src/lib/comprehension.ts"]),{context:compContext});
await compModule.link(()=>assert.fail("Unexpected comprehension import"));
await compModule.evaluate();
const compHelpers=Object.fromEntries(Object.keys(compModule.namespace).map(k=>[k,compModule.namespace[k]]));
const detailMap=vm.runInNewContext("("+patched[detailPath].match(/const API_MODULE_MAP:.*? = (\{[\s\S]*?\});/)[1]+")");
const detailCtx={...compHelpers,MODULE_API_KEY:verifiedModuleMap};
for(const name of ["readDetailGrant","readCurriculumId","readCurriculumText","readDetailCourses","readPassageMastery"]){
  detailCtx[name]=vm.runInNewContext(extractPlain(patched[detailPath],name),detailCtx);
}
const {readDetailGrant:detailGrant,readDetailCourses:detailCourses,readCurriculumId:detailId,readPassageMastery:passageMastery}=detailCtx;
const detailLesson={lesson_id:"synthetic-1",lesson_name:"Synthetic lesson"};
const detailCourse={course_id:1,course_name:"Synthetic course",lessons:[detailLesson]};
const detailComp=["Foundation","Intermediate","Advanced"].map((level,i)=>({course_id:i+1,course_name:level,
  lessons:[{lesson_id:"synthetic-passage-"+(i+1),lesson_name:"Synthetic passage "+(i+1)}]}));
const detailEndpoint={wordsprint:"/practice/courses",spellingsprint:"/practice/spelling/courses",mathsprint:"/practice/math/lessons",
  nvrsprint:"/practice/nvr/lessons",comprehensionsprint:"/practice/comprehension/courses",grammarsprint:"/practice/grammar/courses"};
const detailPayload=slug=>slug==="mathsprint"||slug==="nvrsprint"?{lessons:[detailLesson]}:
  {courses:slug==="comprehensionsprint"?detailComp:[detailCourse]};
{
  // Existing effect publishes late curriculum for a replaced token and invents positional lesson IDs.
  const p=await load(original);seed(p,"student");const d=deferred(),calls=[],events=[];
  const oldCtx={usesApi:true,token:p.a.getToken(),apiConfig:detailMap.wordsprint,API_BASE:"https://synthetic.invalid",
    testUser:false,apiFetch:async url=>{calls.push(url);return d.promise;},useEffect:f=>f(),
    setApiLoading:v=>events.push(["Loading",v]),setApiError:v=>events.push(["Error",v]),setApiCourses:v=>events.push(["Courses",v]),
    ...compHelpers};
  runMockEffect(original[detailPath],oldCtx,"  }, [usesApi, token, apiConfig]");
  p.a.storeToken("replacement");
  d.resolve({ok:true,json:async()=>[{course_id:1,course_name:"Synthetic course",lessons:[{lesson_name:"Synthetic missing identity"}]}]});
  await tick();await tick();
  const result=events.find(([k])=>k==="Courses")[1];
  assert.equal(result[0].lessons[0].id,"1");baseline++;
  assert.equal(calls.length,1);assert.equal(p.a.getToken(),"replacement");assert.equal(result.length,1);baseline++;
  // A string "false" is truthy in the old summary handling, opening the next level.
  for(const admin of [false,true]){
    const seen=[],old={...oldCtx,apiConfig:detailMap.comprehensionsprint,testUser:admin,
      apiFetch:async url=>({ok:true,json:async()=>url.includes("passage-summary")?{mastered:admin?false:"false"}:detailComp}),
      setApiCourses:v=>seen.push(v)};
    runMockEffect(original[detailPath],old,"  }, [usesApi, token, apiConfig]");
    await tick();await tick();
    assert.equal(seen[0][1].locked,false);baseline++;
  }
  assert.ok(original[detailPath].includes("const hasFullAccess = testUser || access === \"full\""));baseline++;
  assert.ok(original[detailPath].includes("mockProgress.find"));baseline++;
  assert.ok(original[cardPath].includes("${queryParam}=${lesson.id}"));baseline++;
}
{
  for(const slug of Object.keys(detailMap)){
    const row={unlocked:true,completed_lessons:1,total_lessons:4,completion_percent:25};
    assert.deepEqual(plain(detailGrant({modules:{[verifiedModuleMap[slug]]:row}},slug)),{unlocked:true,progress:{completed:1,total:4,percentage:25}});repair++;
    assert.deepEqual(plain(detailGrant({modules:{[verifiedModuleMap[slug]]:{...row,unlocked:false}}},slug)),{unlocked:false});repair++;
  }
  for(const raw of [null,{},[],{modules:null},{modules:[]},{modules:{spelling:{unlocked:"true"}}},
    {modules:{maths:{unlocked:true},math:{unlocked:false}}},{modules:{maths:{unlocked:true},math:[]}},
    {modules:{words:{unlocked:true}}}]){
    assert.equal(detailGrant(raw,"mathsprint"),null);repair++;
  }
  assert.equal(detailGrant({modules:{math:{unlocked:true}}},"mathsprint").unlocked,true);repair++;
  assert.equal(detailGrant({modules:{spelling:{unlocked:true}}},"__proto__"),null);repair++;
  for(const invalid of [{completed_lessons:-1,total_lessons:4},{completed_lessons:5,total_lessons:4},
    {completed_lessons:0,total_lessons:0},{completed_lessons:0.5,total_lessons:4}]){
    assert.deepEqual(plain(detailGrant({modules:{spelling:{unlocked:true,...invalid}}},"spellingsprint")),{unlocked:true});repair++;
  }
  assert.deepEqual(plain(detailGrant({modules:{spelling:{unlocked:true,completed_lessons:0,total_lessons:4,completion_percent:100}}},"spellingsprint")),
    {unlocked:true,progress:{completed:0,total:4}});repair++;
  assert.deepEqual(plain(detailGrant({modules:{spelling:{unlocked:true,completed_lessons:0,total_lessons:4,completion_percent:0}}},"spellingsprint")),
    {unlocked:true,progress:{completed:0,total:4,percentage:0}});repair++;
  for(const id of [null,{},[],0,-1,1.5,NaN,Infinity,""," "," trailing ","a\x00b","\ud800"]){assert.equal(detailId(id),null);repair++;}
  for(const id of [1,"1","synthetic&mode=preview","__proto__"]){assert.equal(detailId(id),String(id));repair++;}
  for(const mode of ["math","nvr","words","spelling","grammar","comprehension"]){
    for(const raw of [null,{},[null],[{}]]){assert.equal(detailCourses(raw,mode),null);repair++;}
    assert.deepEqual(plain(detailCourses([],mode)),[]);repair++;
  }
  assert.equal(detailCourses([], "other"),null);repair++;
  for(const mode of ["math","nvr"]){
    for(const raw of [[{lesson_name:"Missing id"}],[{lesson_id:1}],[detailLesson,{...detailLesson}]]){
      assert.equal(detailCourses(raw,mode),null);repair++;
    }
    const rows=[{lesson_id:1,display_name:"Synthetic A",topic:{name:"__proto__"}},{lesson_id:2,lesson_name:"Synthetic B",topic_name:"__proto__"},
      {lesson_id:3,lesson_name:"E2E synthetic"},{lesson_id:4,lesson_name:"Synthetic C",topic_name:"Topic"}];
    const parsed=detailCourses({lessons:rows},mode);
    assert.deepEqual(plain(parsed.find(c=>c.id==="__proto__").lessons.map(l=>l.id)),["1","2"]);repair++;
    assert.equal(parsed.flatMap(c=>c.lessons).length,3);repair++;
  }
  for(const mode of ["words","spelling","grammar","comprehension"]){
    const name=mode==="comprehension"?"Foundation":"Synthetic course";
    const course={course_id:1,course_name:name,lessons:[detailLesson]};
    for(const raw of [[{...course,lessons:null}],[{...course,lessons:[{lesson_name:"Missing id"}]}],
      [{...course,lessons:[{lesson_id:1}]}],[course,{...course,course_id:2}],[course,{...course,lessons:[]}]]){
      assert.equal(detailCourses(raw,mode),null);repair++;
    }
    assert.equal(detailCourses({data:[course]},mode)[0].lessons[0].id,"synthetic-1");repair++;
    assert.deepEqual(plain(detailCourses([{...course,lessons:[{lesson_id:2,lesson_name:"Second",lesson_order:2},
      {...detailLesson,lesson_order:1},{lesson_id:3,lesson_name:"E2E synthetic",lesson_order:3}]}],mode)[0].lessons.map(l=>l.id)),["synthetic-1","2"]);repair++;
  }
  assert.equal(detailCourses([{...detailCourse,course_name:"Unrecognized level"}],"comprehension"),null);repair++;
  assert.equal(detailCourses([{...detailCourse,course_name:"beginner"}],"comprehension")[0].name,"Foundation");repair++;
  for(const value of [null,{},[],{mastered:"false"},{mastered:"true",accuracy:100},{accuracy:"100"},{accuracy:-1},{accuracy:101},{accuracy:NaN},{mastered:true,attempted:0},{accuracy:80,attempted:0},
    {mastered:true,attempted:"1"},{mastered:true,attempted:1,correct:2},{mastered:true,accuracy:101}]){
    assert.equal(passageMastery(value),null);repair++;
  }
  for(const [value,result] of [[{mastered:false},false],[{mastered:true},true],[{accuracy:0},false],[{accuracy:79},false],[{accuracy:80},true],[{accuracy:100},true],[{mastered:true,attempted:3,correct:3},true],[{accuracy:0,attempted:0,correct:0},false]]){
    assert.equal(passageMastery(value),result);repair++;
  }
}
function detailEnv(p,slug){
  const token=p.a.getToken(),revision=p.a.getSessionRevision(),events=[];
  let cleanup;
  const c={...detailCtx,API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,fetchMe:p.api.fetchMe,
    verifyUatSessionIdentity:p.b.verifyUatSessionIdentity,token,revision,session:p.a.bindUatSession(token,revision),
    moduleSlug:slug,apiConfig:detailMap[slug],module:detailMap[slug]?{}:undefined,COMPREHENSION_LOCK_MESSAGE:"Previous level mastery has not been confirmed",
    useEffect:f=>{cleanup=f()},setGrant:x=>events.push(["Grant",x]),setApiCourses:x=>events.push(["Courses",x]),
    setApiLoading:x=>events.push(["Loading",x]),setApiError:x=>events.push(["Error",x])};
  return {events,run:()=>runMockEffect(patched[detailPath],c,"  }, [token, revision, moduleSlug, apiConfig, module]"),cancel:()=>cleanup?.()};
}
// Run the exact effect for all subjects and all three identities, including explicit denies.
for(const slug of Object.keys(detailMap)){
  for(const role of ["student","teacher","admin"]){
    for(const unlocked of [true,false]){
      const calls=[];
      const p=await load(enabled,testOrigin,async (u,o)=>{
        const url=new URL(u);calls.push(url.pathname);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
        if(url.pathname==="/me")return {ok:true,json:async()=>identity(role)};
        if(url.pathname==="/dashboard")return {ok:true,json:async()=>({modules:{[verifiedModuleMap[slug]]:{unlocked}}})};
        if(url.pathname==="/practice/comprehension/passage-summary"){
          assert.equal(slug,"comprehensionsprint");assert.ok(detailComp.some(c=>c.lessons[0].lesson_id===url.searchParams.get("passage_id")));
          return {ok:true,json:async()=>({mastered:false})};
        }
        assert.equal(url.pathname,detailEndpoint[slug]);return {ok:true,json:async()=>detailPayload(slug)};
      });
      seed(p,role);const h=detailEnv(p,slug);h.run();await tick();await tick();
      assert.equal(h.events.filter(([k])=>k==="Grant").length,1);
      const result=h.events.filter(([k])=>k==="Courses");
      assert.equal(result.length,unlocked?1:0);
      if(unlocked&&slug==="comprehensionsprint")assert.deepEqual(plain(result[0][1].map(c=>c.locked)),[false,true,true]);
      const expected=unlocked?["/me","/dashboard",detailEndpoint[slug]]:["/me","/dashboard"];
      if(unlocked&&slug==="comprehensionsprint")expected.push(...Array(3).fill("/practice/comprehension/passage-summary"));
      assert.deepEqual(calls,expected);repair++;
    }
  }
}
for(const mode of ["anonymous","stale-anonymous","disabled","unknown-slug","invalid-identity","me-error","me-response-late","me-body-late",
  "dashboard-error","dashboard-response-late","dashboard-body-late","dashboard-unknown","dashboard-contradiction",
  "curriculum-error","curriculum-response-late","curriculum-body-late","curriculum-aba","curriculum-malformed","curriculum-empty",
  "summary-response-late","summary-body-late","summary-aba","summary-cancelled","summary-error","summary-malformed","summary-partial","summary-success"]){
  const d=deferred(),calls=[];
  const isSummary=mode.startsWith("summary");
  const slug=mode==="unknown-slug"?"not-authorized":isSummary?"comprehensionsprint":"mathsprint";
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
    const url=new URL(u);calls.push(url.pathname);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    if(url.pathname==="/me"){
      if(mode==="me-response-late")return d.promise;
      return {ok:mode!=="me-error",json:()=>mode==="me-body-late"?d.promise:Promise.resolve(identity(mode==="invalid-identity"?"owner":"student"))};
    }
    if(url.pathname==="/dashboard"){
      if(mode==="dashboard-response-late")return d.promise;
      return {ok:mode!=="dashboard-error",json:()=>mode==="dashboard-body-late"?d.promise:Promise.resolve(
        mode==="dashboard-unknown"?{modules:{}}:mode==="dashboard-contradiction"?{modules:{maths:{unlocked:true},math:{unlocked:false}}}:
        {modules:{[verifiedModuleMap[slug]]:{unlocked:true}}})};
    }
    if(url.pathname==="/practice/comprehension/passage-summary"){
      assert.equal(slug,"comprehensionsprint");
      const id=url.searchParams.get("passage_id");
      if(mode==="summary-response-late")return d.promise;
      const value=mode==="summary-malformed"?{mastered:"false"}:{mastered:mode!=="summary-partial"||id.endsWith("-1")};
      return {ok:mode!=="summary-error",json:()=>["summary-body-late","summary-aba","summary-cancelled"].includes(mode)?d.promise:Promise.resolve(value)};
    }
    assert.equal(url.pathname,detailEndpoint[slug]);
    if(mode==="curriculum-response-late")return d.promise;
    return {ok:mode!=="curriculum-error",json:()=>["curriculum-body-late","curriculum-aba"].includes(mode)?d.promise:
      Promise.resolve(mode==="curriculum-malformed"?{}:mode==="curriculum-empty"?[]:detailPayload(slug))};
  });
  if(!mode.includes("anonymous"))seed(p,"student");
  const h=detailEnv(p,slug);if(mode==="stale-anonymous")p.a.storeToken("replacement");
  h.run();await tick();
  if(mode.endsWith("late"))p.a.storeToken("replacement");
  if(mode.endsWith("aba")){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="summary-cancelled")h.cancel();
  const response=body=>({ok:true,json:async()=>body});
  d.resolve(mode==="me-response-late"?response(identity("student")):mode==="me-body-late"?identity("student"):
    mode==="dashboard-response-late"?response({modules:{maths:{unlocked:true}}}):mode==="dashboard-body-late"?{modules:{maths:{unlocked:true}}}:
    mode==="curriculum-response-late"?response(detailPayload(slug)):mode.startsWith("curriculum")?detailPayload(slug):
    mode==="summary-response-late"?response({mastered:true}):{mastered:true});
  await tick();await tick();
  const success=["curriculum-empty","summary-error","summary-malformed","summary-partial","summary-success"].includes(mode);
  const data=h.events.filter(([k])=>k==="Courses");
  assert.equal(data.length,success?1:0,mode);
  if(mode==="curriculum-empty")assert.deepEqual(plain(data[0][1]),[]);
  if(isSummary&&success){
    const expected=mode==="summary-success"?[false,false,false]:mode==="summary-partial"?[false,false,true]:[false,true,true];
    assert.deepEqual(plain(data[0][1].map(c=>c.locked)),expected,mode);
  }
  const noCall=["anonymous","stale-anonymous","disabled","unknown-slug"].includes(mode);
  const onlyMe=["invalid-identity","me-error","me-response-late","me-body-late"].includes(mode);
  const onlyDashboard=mode.startsWith("dashboard");
  const expected=noCall?[]:onlyMe?["/me"]:onlyDashboard?["/me","/dashboard"]:["/me","/dashboard",detailEndpoint[slug]];
  if(isSummary)expected.push(...Array(3).fill("/practice/comprehension/passage-summary"));
  assert.deepEqual(calls,expected,mode);repair++;
}
{
  const src=patched[detailPath];
  assert.ok(src.includes("JSON.stringify([revision, moduleSlug])"));
  assert.ok(src.includes("if (token && !session.isCurrent()) return null"));
  assert.ok(!/mockProgress|module\.courses|isAdmin\(|purchaseConfig|\/pricing|\bfetch\(|\?mode=preview/.test(src));
  assert.ok(src.includes("apiCourses === null"));
  assert.ok(src.includes("encodeURIComponent(firstApiLesson.id)"));
  assert.ok(patched[cardPath].includes("encodeURIComponent(lesson.id)"));
  const old=vm.runInNewContext("`/practice/session/wordsprint?lesson_id=${lesson.id}`",{lesson:{id:"synthetic&mode=preview"}});
  const fixed=vm.runInNewContext("`/practice/session/wordsprint?lesson_id=${encodeURIComponent(lesson.id)}`",{lesson:{id:"synthetic&mode=preview"}});
  assert.equal(new URL(old,"https://synthetic.invalid").searchParams.get("mode"),"preview");
  assert.equal(new URL(fixed,"https://synthetic.invalid").searchParams.get("mode"),null);
  assert.equal(new URL(fixed,"https://synthetic.invalid").searchParams.get("lesson_id"),"synthetic&mode=preview");repair++;
}
// PracticeHub: prove early personalized entry is not a real entitlement,
// and exercise exact current-session dashboard effect + shared parser.
const hubPath="src/pages/PracticeHub.tsx",oldHubCardPath="src/components/practice/PracticeModuleCard.tsx";
const hubContext={MODULE_API_KEY:verifiedModuleMap};
const hubReadGrants=vm.runInNewContext(extractPlain(patched[modulesPath],"readModuleGrants"),hubContext);
const hubReadCard=vm.runInNewContext(extractPlain(patched[hubPath],"readPracticeHubCard"),hubContext);
const hubSlugs=Object.keys(verifiedModuleMap);
{
  // Original exact condition: one non-maths grant enabled a maths quick drill.
  const source=original[hubPath];
  const a=source.indexOf("  const loggedIn = isAuthenticated();"),b=source.indexOf("  return (",a);
  const c={practiceModules:hubSlugs.map(slug=>({slug})),isAuthenticated:()=>true,
    useDashboardData:()=>({data:{modules:{spelling:{unlocked:true}}},getAccess:slug=>slug==="spellingsprint"?"full":"locked",getModuleData:()=>({})})};
  const shown=vm.runInNewContext("(()=>{"+source.slice(a,b)+"return shouldShowPersonalizedPractice;})()",c);
  assert.equal(shown,true);assert.ok(source.includes('<QuickDrillCard moduleSlug="mathsprint"'));baseline++;
  assert.ok(source.includes("mockRecommendations.slice(0, 2)")&&source.includes("<ContinueLearningSection />")&&source.includes("<DailyGoalCard />"));baseline++;
  assert.ok(source.includes("completionPercent: modData.completion_percent ?? 0"));baseline++;
  assert.ok(source.includes('to="/practice/session/mathsprint?mode=preview"'));baseline++;
  // Execute existing card's exact purchase handler only with local mocks.
  const card=original[oldHubCardPath],buy=extractPlain(card,"handleBuyClick");
  const calls=[],context={isAuthenticated:()=>true,module:{slug:"synthetic"},buyUrl:"https://synthetic.invalid",
    storePurchaseIntent:v=>calls.push(["intent",v]),navigate:v=>calls.push(["navigate",v]),window:{open:(...v)=>calls.push(["open",...v])}};
  vm.runInNewContext(buy,context)();
  assert.deepEqual(calls,[["open","https://synthetic.invalid","_blank"]]);baseline++;
  calls.length=0;context.isAuthenticated=()=>false;
  vm.runInNewContext(buy,context)();
  assert.equal(calls[0][0],"intent");assert.deepEqual(calls[1],["navigate","/account"]);baseline++;
  assert.ok(card.includes("Purchased ✓")&&card.includes("`/practice/session/${module.slug}`"));baseline++;
}
{
  for(const slug of hubSlugs){
    assert.deepEqual(plain(hubReadCard(null,slug)),{access:"unknown",route:null});repair++;
    const grant=hubReadGrants({modules:{[verifiedModuleMap[slug]]:{unlocked:true,completed_lessons:0,total_lessons:5,completion_percent:0}}});
    for(const other of hubSlugs){
      const card=hubReadCard(grant,other);
      assert.deepEqual(plain(card),other===slug?{access:"granted",route:"/practice/module/"+slug,progress:{completed:0,total:5,percentage:0}}:
        {access:"unknown",route:null});
      repair++;
    }
    const denied=hubReadGrants({modules:{[verifiedModuleMap[slug]]:{unlocked:false,completed_lessons:5,total_lessons:5,completion_percent:100}}});
    assert.deepEqual(plain(hubReadCard(denied,slug)),{access:"denied",route:null});repair++;
    const partial=hubReadGrants({modules:{[verifiedModuleMap[slug]]:{unlocked:true,completed_lessons:2,total_lessons:5,completion_percent:100}}});
    assert.deepEqual(plain(hubReadCard(partial,slug)),{access:"granted",route:"/practice/module/"+slug,progress:{completed:2,total:5}});repair++;
  }
  assert.deepEqual(plain(hubReadCard({unknown:{unlocked:true}},"unknown")),{access:"unknown",route:null});repair++;
  assert.deepEqual(plain(hubReadCard(Object.create({mathsprint:{unlocked:true}}),"mathsprint")),{access:"unknown",route:null});repair++;
  assert.deepEqual(plain(hubReadCard({["__proto__"]:{unlocked:true}},"__proto__")),{access:"unknown",route:null});repair++;
  for(const raw of [null,{},[],{modules:{}},{modules:{maths:{unlocked:true},math:{unlocked:false}}},
    {modules:{maths:{unlocked:"true"}}},{modules:{maths:{attempts:5}}}]){
    assert.deepEqual(plain(hubReadCard(hubReadGrants(raw),"mathsprint")),{access:"unknown",route:null});repair++;
  }
  assert.deepEqual(plain(hubReadCard(hubReadGrants({modules:{math:{unlocked:true}}}),"mathsprint")),{access:"granted",route:"/practice/module/mathsprint"});repair++;
}
function hubEnv(p){
  const token=p.a.getToken(),revision=p.a.getSessionRevision(),events=[];
  let cleanup;
  const c={token,revision,session:p.a.bindUatSession(token,revision),API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,fetchMe:p.api.fetchMe,
    verifyUatSessionIdentity:p.b.verifyUatSessionIdentity,readModuleGrants:hubReadGrants,
    useEffect:f=>{cleanup=f()},setGrants:x=>events.push(["Grant",x]),setLoading:x=>events.push(["Loading",x])};
  return {events,run:()=>runMockEffect(patched[hubPath],c,"  }, [token, revision]"),cancel:()=>cleanup?.()};
}
for(const role of ["student","teacher","admin"]){
  for(const slug of hubSlugs){
    for(const unlocked of [true,false]){
      const calls=[];
      const p=await load(enabled,testOrigin,async(u,o)=>{
        const url=new URL(u);calls.push(url.pathname);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
        if(url.pathname==="/me")return {ok:true,json:async()=>identity(role)};
        assert.equal(url.pathname,"/dashboard");
        return {ok:true,json:async()=>({modules:{[verifiedModuleMap[slug]]:{unlocked}}})};
      });
      seed(p,role);const h=hubEnv(p);h.run();await tick();await tick();
      assert.deepEqual(calls,["/me","/dashboard"]);
      const result=h.events.filter(([k])=>k==="Grant");assert.equal(result.length,1);
      const cards=hubSlugs.map(other=>hubReadCard(result[0][1],other));
      assert.deepEqual(plain(cards.flatMap(c=>c.route?[c.route]:[])),unlocked?["/practice/module/"+slug]:[]);
      assert.equal(cards[hubSlugs.indexOf(slug)].access,unlocked?"granted":"denied");repair++;
    }
  }
}
for(const mode of ["anonymous","stale-anonymous","disabled","invalid-identity","me-error","me-response-late","me-body-late","me-transport",
  "dashboard-error","dashboard-unknown","dashboard-math-conflict","dashboard-malformed","dashboard-response-late","dashboard-body-late",
  "dashboard-aba","dashboard-cancelled","dashboard-transport","dashboard-deny","dashboard-empty-progress","dashboard-zero"]){
  const d=deferred(),calls=[];
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
    const url=new URL(u);calls.push(url.pathname);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    if(url.pathname==="/me"){
      if(mode==="me-response-late")return d.promise;
      if(mode==="me-transport")throw Error("synthetic outage");
      return {ok:mode!=="me-error",json:()=>mode==="me-body-late"?d.promise:Promise.resolve(identity(mode==="invalid-identity"?"owner":"student"))};
    }
    assert.equal(url.pathname,"/dashboard");
    if(mode==="dashboard-response-late")return d.promise;
    if(mode==="dashboard-transport")throw Error("synthetic outage");
    const payload=mode==="dashboard-unknown"?{modules:{}}:mode==="dashboard-math-conflict"?{modules:{maths:{unlocked:true},math:{unlocked:false}}}:
      mode==="dashboard-malformed"?{modules:{maths:{unlocked:"true"}}}:mode==="dashboard-deny"?{modules:{maths:{unlocked:false}}}:
      mode==="dashboard-zero"?{modules:{maths:{unlocked:true,completed_lessons:0,total_lessons:5,completion_percent:0}}}:{modules:{maths:{unlocked:true}}};
    return {ok:mode!=="dashboard-error",json:()=>["dashboard-body-late","dashboard-aba","dashboard-cancelled"].includes(mode)?d.promise:Promise.resolve(payload)};
  });
  if(!mode.includes("anonymous"))seed(p,"student");
  const h=hubEnv(p);if(mode==="stale-anonymous")p.a.storeToken("replacement");
  h.run();await tick();
  if(mode.endsWith("late"))p.a.storeToken("replacement");
  if(mode==="dashboard-aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
  if(mode==="dashboard-cancelled")h.cancel();
  const response=body=>({ok:true,json:async()=>body});
  const payload={modules:{maths:{unlocked:true}}};
  d.resolve(mode==="me-response-late"?response(identity("student")):mode==="me-body-late"?identity("student"):
    mode==="dashboard-response-late"?response(payload):payload);
  await tick();await tick();
  const found=h.events.filter(([k])=>k==="Grant"),success=["dashboard-deny","dashboard-empty-progress","dashboard-zero"].includes(mode);
  assert.equal(found.length,success?1:0,mode);
  if(success){
    const card=hubReadCard(found[0][1],"mathsprint");
    assert.equal(card.access,mode==="dashboard-deny"?"denied":"granted");
    assert.equal(card.progress?.percentage,mode==="dashboard-zero"?0:undefined);
  }
  const noCall=["anonymous","stale-anonymous","disabled"].includes(mode);
  const onlyMe=["invalid-identity","me-error","me-response-late","me-body-late","me-transport"].includes(mode);
  assert.deepEqual(calls,noCall?[]:onlyMe?["/me"]:["/me","/dashboard"],mode);repair++;
}
{
  const src=patched[hubPath];
  assert.ok(src.includes("import { readModuleGrants } from \"./MyModules\""));
  assert.ok(patched[modulesPath].includes("export { readModuleGrants }"));
  assert.ok(src.includes("<PracticeHubContent key={revision}"));
  assert.ok(src.includes("if (token && !session.isCurrent()) return null"));
  assert.ok(src.includes("card.route ?")&&src.includes("<Link to={card.route}>"));
  assert.ok(!/mockRecommendations|mockRecentActivity|DailyGoalCard|ContinueLearningSection|RecommendationCard|QuickDrillCard|PracticeModuleCard|PRACTICE_MODULE_PURCHASES|isAdmin\(|useDashboardData\(|storePurchaseIntent|window\.open|\?mode=preview|\/account\?tab=register|\/practice\/session\/|\bfetch\(/.test(src));
  assert.ok(src.includes("card.progress.percentage !== undefined"));repair++;
}
// Alternate online-practice entry shares the verified hub; no purchase
// success or subject entitlement may be inferred from its URL.
const onlinePath="src/pages/OnlinePractice.tsx";
{
  const src=original[onlinePath];
  const events=[];
  const oldCtx={searchParams:new URLSearchParams("purchase=success"),toast:v=>events.push(["toast",v]),
    setSearchParams:(...v)=>events.push(["search",...v]),useEffect:f=>f()};
  runMockEffect(src,oldCtx,"  }, []");
  assert.equal(events[0][0],"toast");assert.match(events[0][1].title,/Purchase successful/);baseline++;
  const a=src.indexOf("  const hasAnyUnlocked ="),b=src.indexOf("  return (",a);
  const c={dashboardData:{modules:{spelling:{unlocked:true}}},loggedIn:true,
    allModules:hubSlugs.map(slug=>({slug})),getAccess:slug=>slug==="spellingsprint"?"full":"locked"};
  const paid=vm.runInNewContext("(()=>{"+src.slice(a,b)+"return isPaid;})()",c);
  assert.equal(paid,true);assert.ok(src.includes('to="/practice/session/mathsprint"'));baseline++;
  assert.ok(src.includes("mockRecommendations.slice")&&src.includes("<QuickDrillCard moduleSlug=\"mathsprint\""));baseline++;
  assert.ok(src.includes("moduleData.completion_percent ?? 0")&&src.includes("<ProgressOverviewSection />"));baseline++;
  const staged=patched[onlinePath];
  assert.ok(staged.includes('<Link to="/practice">Open practice modules</Link>'));
  assert.ok(!/useEffect|useSearchParams|purchase|toast|isAuthenticated\(|isAdmin\(|useDashboardData\(|mockRecommendations|QuickDrillCard|PracticeModuleCard|ContinueLearningSection|ProgressOverviewSection|\/practice\/session\/|\/pricing|\/account\?tab=register|\bfetch\(|apiFetch/.test(staged.replace(/\/\/[^\n]*/g,"")));
  assert.ok(staged.includes("Adaptive AI and personalized feedback require verified UAT evidence"));
  assert.ok(patched["src/App.tsx"].includes('path="/practice" element={<PracticeHub />}'));
  repair++;
}
// Generic session result URL is not evidence of an attempt or permission.
const resultsPath="src/pages/Results.tsx";
{
  const src=original[resultsPath];
  const a=src.indexOf("  const { sessionId }"), b=src.indexOf("  return (",a);
  assert.ok(a>=0&&b>a);
  // Execute old real route parameter and fake result initialization.
  for(const sessionId of ["unknown-id","another-principal-session","another-subject-session"]){
    const fake=vm.runInNewContext("(()=>{"+src.slice(a,b).replace("<{ sessionId: string }>", "")+"return result;})()",
      {useParams:()=>({sessionId})});
    assert.equal(fake.moduleSlug,"mathsprint");assert.equal(fake.score,8);
    assert.equal(fake.total,10);assert.equal(fake.accuracy,80);baseline++;
  }
  assert.ok(src.includes("Session Complete!")&&src.includes("result.xpEarned")&&src.includes("result.strengths")&&src.includes("result.nextLesson"));baseline++;
  assert.equal((src.match(/to=\{`\/practice\/session\/\$\{result\.moduleSlug\}`\}/g)||[]).length,2);baseline++;
  const staged=patched[resultsPath];
  const entry=staged.slice(staged.indexOf("const Results ="),staged.indexOf("export default Results"));
  const body=entry.slice(entry.indexOf("<main"),entry.indexOf("</main>")+7);
  assert.ok(body.includes("Session results unavailable")&&body.includes('role="status"'));repair++;
  assert.ok(body.includes("No score, completion or next lesson can be confirmed here."));repair++;
  // Static route markup: cannot interpolate an ID, cached result, role, grade or subject.
  assert.ok(!/[{}]/.test(entry));
  assert.ok(!/useParams|useLocation|useSearchParams|localStorage|sessionStorage|fetch|apiFetch|useEffect|useState|navigate|onClick|sessionId|result\.[A-Za-z_$]/.test(entry));repair++;
  assert.deepEqual([...body.matchAll(/<Link to="([^"]+)"/g)].map(m=>m[1]),["/practice"]);
  assert.ok(!/Practice Again|Review Module|Recommended Next|Session Complete!|MathSprint|XP|streak|\b80%/.test(body));repair++;
  assert.ok(patched["src/App.tsx"].includes('path="/results/:sessionId" element={<Results />}'));
  assert.ok(patched["src/App.tsx"].includes('path="/practice" element={<PracticeHub />}'));
  assert.ok(patched[hubPath].includes("readModuleGrants")&&patched[hubPath].includes("useSyncExternalStore"));repair++;
}

// Existing printable checkout and catalogue boundaries. Synthetic URLs only;
// execute actual helpers and callbacks with no real provider or network.
const papersMain="src/pages/PrintablePapers.tsx", papersSubject="src/pages/PrintablePapersSubject.tsx", papersSet="src/pages/PrintablePapersSet.tsx";
const checkoutPath="src/lib/gumroadRedirect.ts", readyPath="src/lib/printablePurchaseReadiness.ts", cataloguePath="src/lib/printablePapersData.ts";
const purchaseIntentPath="src/lib/purchaseIntent.ts", sampleModalPath="src/components/practice/PrintableSamplePreviewModal.tsx";
const fakeCheckout="https://kiarolabs.gumroad.com/l/synthetic-only";
async function checkoutEnv45(src,role){
  const values=new Map(), opens=[], nav=[], reads=[], writes=[];
  const storage={
    getItem:k=>{reads.push(k);return values.get(k)??null;},
    setItem:(k,v)=>{writes.push(k);values.set(k,String(v));},
    removeItem:k=>{writes.push(k);values.delete(k);}
  };
  const ctx=vm.createContext({localStorage:storage,window:{open:(...a)=>opens.push(a)},fetch:()=>assert.fail("no network")});
  const auth=new vm.SyntheticModule(["isAuthenticated"],function(){this.setExport("isAuthenticated",()=>role!=="anonymous");},{context:ctx});
  const make=path=>new vm.SourceTextModule(stripTypeScriptTypes(src[path]),{context:ctx});
  const intent=make(purchaseIntentPath), ready=make(readyPath), checkout=make(checkoutPath), catalogue=make(cataloguePath);
  await checkout.link(specifier=>{
    if(specifier==="@/lib/auth")return auth;
    if(specifier==="@/lib/purchaseIntent")return intent;
    assert.fail("unexpected checkout import: "+specifier);
  });
  for(const module of [ready,catalogue]){await module.link(()=>assert.fail("unexpected import"));await module.evaluate();}
  await checkout.evaluate();
  return {checkout:checkout.namespace,ready:ready.namespace,catalogue:catalogue.namespace,opens,nav,reads,writes,values};
}
{
  for(const role of ["anonymous","student","teacher","admin"]){
    const old=await checkoutEnv45(original,role), fixed=await checkoutEnv45(patched,role);
    const returnPath="/printable-papers?query=synthetic";
    old.checkout.handleGumroadBuy(fakeCheckout,"synthetic-id",returnPath,x=>old.nav.push(x));
    if(role==="anonymous"){
      assert.deepEqual(old.nav,["/account"]);
      assert.equal(JSON.parse(old.values.get("kiarolabs_purchase_intent")).returnPath,returnPath+"&purchase=success");
      assert.deepEqual(old.opens,[]);
    }else{
      assert.deepEqual(old.opens,[[fakeCheckout,"_blank"]]);
      assert.deepEqual(old.nav,[]);
    }
    baseline++;
    // Test both valid-looking and malicious/untrusted URLs even when the caller
    // directly invokes the callback and bypasses a disabled button.
    for(const url of [fakeCheckout,"https://synthetic.example.invalid/checkout","javascript:synthetic",null]){
      fixed.checkout.handleGumroadBuy(url,"synthetic-id",returnPath,x=>fixed.nav.push(x));
      assert.deepEqual(fixed.opens,[]);assert.deepEqual(fixed.nav,[]);
      assert.deepEqual(fixed.reads,[]);assert.deepEqual(fixed.writes,[]);assert.equal(fixed.values.size,0);repair++;
    }
    if(role==="anonymous"){
      // Real readiness implementation formerly accepted a URL shape as purchase readiness.
      for(const subject of ["maths","comprehension","verbal-reasoning","english"]){
        for(const kind of ["paper","pack"]){
          const input={subject,kind,gumroadUrl:fakeCheckout};
          assert.equal(old.ready.isPrintablePurchaseReady(input),true);
          assert.equal(old.ready.getPrintableCtaState(input),"ready");baseline++;
          assert.equal(fixed.ready.isPrintablePurchaseReady(input),false);
          assert.equal(fixed.ready.getPrintableCtaState(input),"available_soon");repair++;
        }
      }
      for(const url of [undefined,null,"","https://gumroad.com/l/kiarolabs-placeholder","https://synthetic.example.invalid","javascript:synthetic"]){
        const input={subject:"maths",kind:"paper",gumroadUrl:url};
        assert.equal(fixed.ready.isPrintablePurchaseReady(input),false);
        assert.equal(fixed.ready.getPrintableCtaState(input),"available_soon");repair++;
      }
      assert.equal(fixed.ready.isPrintablePurchaseReady({subject:"unknown",gumroadUrl:fakeCheckout}),false);repair++;

      // Execute the actual set-route initialization and actual local catalogue
      // lookup, not a reconstruction of subject maps.
      function setLookup(src,env,subject,setId){
        const text=src[papersSet];
        const from=text.indexOf("  const { subject, setId }"),to=text.indexOf("  if (!result)",from);
        assert.ok(from>=0&&to>from);
        const body=text.slice(from,to).replace("  const navigate = useNavigate();\n","");
        return vm.runInNewContext(stripTypeScriptTypes("(()=>{"+body+"return result;})()"),{
          useParams:()=>({subject,setId}),getSetBySubjectAndId:env.catalogue.getSetBySubjectAndId
        });
      }
      for(const subject of ["maths","comprehension"]){
        for(const id of ["set-1junk","1.5","set-01","1e3"]){
          const prior=setLookup(original,old,subject,id);
          assert.equal(prior?.pack.slug,subject);baseline++;
          assert.equal(setLookup(patched,fixed,subject,id),null);repair++;
        }
        for(const id of ["1","set-1"]){
          const result=setLookup(patched,fixed,subject,id);
          assert.equal(result?.pack.slug,subject);
          assert.equal(result?.set.title,old.catalogue.getSetBySubjectAndId(subject,1)?.set.title);repair++;
        }
      }
      for(const [subject,id] of [["unknown","1"],["english","1"],["verbal-reasoning","1"],["maths","0"],["comprehension","-1"],["maths","9007199254740993"],["maths",""],["maths",undefined]]){
        assert.equal(setLookup(patched,fixed,subject,id),null);repair++;
      }
    }
  }
  const old=original[papersMain], fixed=patched[papersMain];
  // Three old effects requested dynamic catalogue, VR and purchase state.
  // Invoke actual effect bodies using synthetic transport and empty responses.
  const calls=[];
  const response={ok:true,json:async()=>({})};
  const context={API_BASE:"https://synthetic.invalid",fetch:async(url)=>{calls.push(url);return response;},
    apiFetch:async(url)=>{calls.push(url);return response;},loggedIn:true,
    setCatalogByProductCode(){},setVrPapers(){},setPurchasedPermalinks(){},setOwnedProductCodes(){},
    useEffect:fn=>fn()};
  const effects=[...old.matchAll(/  useEffect\(\(\) => \{[\s\S]*?\n  \}, (?:\[\]|\[loggedIn\])\);/g)];
  assert.equal(effects.length,3);
  for(const [code] of effects)vm.runInNewContext(stripTypeScriptTypes(code),context);
  await tick();await tick();
  assert.deepEqual(calls,["https://synthetic.invalid/catalog/printables","https://synthetic.invalid/practice/vr/papers","https://synthetic.invalid/purchases/printables"]);baseline++;
  const a=old.indexOf("  const displayedVrPapers ="),b=old.indexOf("  const getCatalogUrl =",a);
  const grant=vm.runInNewContext(old.slice(a,b)+"\nJSON.stringify(displayedVrPapers)",{
    useMemo:f=>f(),testUser:true,vrPapers:[{paperCode:"synthetic-vr",unlocked:false}]
  });
  assert.equal(JSON.parse(grant)[0].unlocked,true);baseline++;
  assert.ok(original[papersSubject].includes('testUser && subject === "verbal-reasoning"')&&original[papersSubject].includes("/printable-papers/upload?"));baseline++;
  // Checked staged routes keep static catalogue, don't fetch or infer entitlement.
  for(const path of [papersMain,papersSubject,papersSet]){
    const src=patched[path];
    assert.ok(!/apiFetch|\bfetch\(|useEffect|useMemo|isAdmin\(|isAuthenticated\(|handleGumroadBuy|storePurchaseIntent|purchasedPermalinks|ownedProductCodes|\bwindow\.open|\/printable-papers\/upload\?|<a[^>]*href=["']https?:|Secure download via Gumroad|\bPurchased\b/.test(src));
    assert.ok(src.includes("Purchases disabled in UAT")&&src.includes("disabled"));
    assert.ok(src.includes("personal entitlements")&&src.includes("not verified"));repair++;
  }
  assert.ok(!/onClick=|View sample|useNavigate/.test(patched[papersSubject])&&!/onClick=|View sample|useNavigate/.test(patched[papersSet]));repair++;
  // Execute the two actual sample-preview click callbacks: only existing
  // repo-local images and no checkout URL or remote PDF are passed.
  const compImages=["/samples/comprehension/comprehension-sample-page-1.jpg","/samples/comprehension/comprehension-answer-sheet-sample.jpg"];
  const vrImages=["/samples/verbal-reasoning/vr-sample-page-1.jpg","/samples/verbal-reasoning/vr-sample-page-2.jpg","/samples/verbal-reasoning/vr-sample-page-3.jpg"];
  const sampleInit=fixed.slice(fixed.indexOf("const VR_SAMPLE_IMAGES"),fixed.indexOf("function renderPendingBundleCta"));
  const vr=JSON.parse(vm.runInNewContext(stripTypeScriptTypes(sampleInit.replace(/function buildVrGumroadUrl[\s\S]*?\n\}/,"function buildVrGumroadUrl(){ return 'synthetic'; }"))+"\nJSON.stringify(buildFallbackVrCards())",{}));
  assert.equal(vr.length,9);assert.ok(vr.every(x=>x.unlocked===false&&x.pdfUrl===null&&x.ready===false));repair++;
  const compInit=fixed.slice(fixed.indexOf("const COMPREHENSION_SAMPLE_IMAGES"),fixed.indexOf("interface ComprehensionSetCard"));
  assert.deepEqual(JSON.parse(vm.runInNewContext(compInit+"\nJSON.stringify(COMPREHENSION_SAMPLE_IMAGES)")),compImages);
  const callbacks=[...fixed.matchAll(/onClick=\{(\(\) =>\s*setPreviewPaper\(\{[\s\S]*?\}\))\s*\}/g)];
  assert.equal(callbacks.length,2);
  for(const [i,[,callback]] of callbacks.entries()){
    const output=[];
    vm.runInNewContext(callback,{setPreviewPaper:x=>output.push(x),COMPREHENSION_SAMPLE_IMAGES:compImages,set:{title:"synthetic"},paper:vr[0]})();
    assert.equal(output.length,1);assert.equal(output[0].gumroadUrl,"");
    assert.equal(output[0].samplePdf,undefined);assert.deepEqual(output[0].sampleImages,i===0?compImages:vrImages);repair++;
  }
  assert.ok(fixed.includes("continueDisabled\n")&&fixed.includes('continueLabel="Purchases disabled in UAT"'));
  const callback=fixed.match(/onContinue=\{(\(\) => undefined)\}/)[1];
  assert.equal(vm.runInNewContext(callback,{window:{open:()=>assert.fail("no external open")}})({gumroadUrl:fakeCheckout}),undefined);repair++;
  assert.ok(patched[sampleModalPath].includes("disabled={!paper || continueDisabled}"));
  assert.ok(patched["src/App.tsx"].includes('path="/printable-papers" element={<PrintablePapers />}')&&patched["src/App.tsx"].includes('path="/printable-papers/:subject" element={<PrintablePapersSubject />}')&&patched["src/App.tsx"].includes('path="/printable-papers/:subject/:setId" element={<PrintablePapersSet />}'));repair++;
}

// Shared navigation is a UI hint only, but it must not advertise an
// unverified principal/admin or clear a replacement account.
const navbarPath46="src/components/Navbar.tsx", navConfigPath46="src/lib/navConfig.ts";
const navModule46=new vm.SourceTextModule(stripTypeScriptTypes(original[navConfigPath46]));
await navModule46.link(()=>assert.fail("unexpected navigation import"));await navModule46.evaluate();
const navConfig46=navModule46.namespace;
function navProjection46(src,context,old=false){
  const text=src[navbarPath46],start=text.indexOf(old?"  const isLoggedIn =":"  const hasCurrentToken ="),
    end=text.indexOf("\n\n",start),g=text.indexOf("  const groups = visibleNav(");
  assert.ok(start>=0&&end>start&&g>=0);
  const defs=text.slice(start,end),groupsDef=text.slice(g,text.indexOf("\n",g));
  return plain(vm.runInNewContext(defs+"\n"+groupsDef+"\n({isLoggedIn,isAdminUser,groups:groups.map(g=>g.label)})",
    {...context,visibleNav:navConfig46.visibleNav,PUBLIC_NAV:navConfig46.PUBLIC_NAV,AUTH_NAV:navConfig46.AUTH_NAV}));
}
function navEffect46(p){
  const events=[],nav=[],dropdown=[],mobile=[],scroll=[],timers=[];
  const token=p.a.getToken(),revision=p.a.getSessionRevision(),session=p.a.bindUatSession(token,revision);
  let cleanup,role=null;
  const c={token,revision,session,verifyUatSessionIdentity:p.b.verifyUatSessionIdentity,fetchMe:p.api.fetchMe,
    setVerifiedRole:r=>{role=r;events.push(r);},useEffect:f=>{cleanup=f();},
    logout:p.a.logout,navigate:x=>nav.push(x),setOpenDropdown:x=>dropdown.push(x),setMobileOpen:x=>mobile.push(x),
    setTimeout:f=>timers.push(f),document:{getElementById:id=>({scrollIntoView:opts=>scroll.push([id,opts])})}};
  const text=patched[navbarPath46];
  const logoutStart=text.indexOf("  function handleLogout()"),logoutEnd=text.indexOf("\n\n",logoutStart);
  const childStart=text.indexOf("  const handleChildNav ="),childEnd=text.indexOf("\n\n  const groups",childStart);
  assert.ok(logoutStart>=0&&logoutEnd>logoutStart&&childStart>=0&&childEnd>childStart);
  const logout=vm.runInNewContext(text.slice(logoutStart,logoutEnd)+"\nhandleLogout",c);
  const child=vm.runInNewContext(stripTypeScriptTypes(text.slice(childStart,childEnd)+"\nhandleChildNav"),c);
  return {events,nav,dropdown,mobile,scroll,timers,logout,child,
    project:()=>navProjection46(patched,{token,session,verifiedRole:role}),
    run:()=>runMockEffect(text,c,"  }, [token, revision, session]"),cancel:()=>cleanup?.(),session};
}
const publicGroups46=plain(navConfig46.visibleNav(navConfig46.PUBLIC_NAV).map(x=>x.label));
const authGroups46=plain(navConfig46.visibleNav(navConfig46.AUTH_NAV).map(x=>x.label));
function expectProjection46(view,role){
  const expected={isLoggedIn:role!==null,isAdminUser:role==="admin",groups:role===null?publicGroups46:authGroups46};
  assert.deepEqual(view,expected);
}
{
  for(const [role,address,admin] of [["student",email,false],["teacher",email,false],["student",legacyEmail,true],["admin",email,true]]){
    const p=await load(original);seed(p,role,address);
    // The original token/role/legacy-email values alone produced auth UI.
    const view=navProjection46(original,{getToken:p.a.getToken,isAdmin:p.b.isAdmin},true);
    assert.deepEqual(view,{isLoggedIn:true,isAdminUser:admin,groups:authGroups46});baseline++;
  }
  const p=await load(original);seed(p,"admin",email);
  const old=original[navbarPath46],start=old.indexOf("  function handleLogout()"),end=old.indexOf("\n\n",start),paths=[];
  const oldHandler=vm.runInNewContext(old.slice(start,end)+"\nhandleLogout",{logout:p.a.logout,navigate:x=>paths.push(x)});
  p.a.storeToken("replacement-synthetic-token");oldHandler();
  assert.equal(p.a.getToken(),null);assert.deepEqual(paths,["/"]);baseline++;
  const intermediate=await load(patched);seed(intermediate,"student",email);
  const view=navProjection46(original,{getToken:intermediate.a.getToken,isAdmin:intermediate.b.isAdmin},true);
  assert.equal(view.isLoggedIn,true);assert.equal(view.isAdminUser,false);baseline++;
}
for(const role of ["student","teacher","admin"]){
  const calls=[];
  const p=await load(enabled,testOrigin,async(u,o)=>{
    calls.push(new URL(u).pathname);
    assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    assert.equal(o.credentials,"omit");assert.equal(o.redirect,"error");
    return {ok:true,json:async()=>identity(role)};
  });
  // Cached role deliberately contradicts the actual server response.
  seed(p,role==="admin"?"student":"admin",legacyEmail);
  const n=navEffect46(p);
  expectProjection46(n.project(),null);n.run();await tick();await tick();
  assert.deepEqual(n.events,[role]);expectProjection46(n.project(),role);
  assert.deepEqual(calls,["/me"]);repair++;
  // Replacing a session invalidates rendered auth state without trusting
  // its previously verified role, even before a fresh component mounts.
  p.a.storeToken("replacement-synthetic-token");
  expectProjection46(n.project(),null);
  n.logout();assert.equal(p.a.getToken(),"replacement-synthetic-token");assert.deepEqual(n.nav,[]);repair++;
}
for(const mode of ["anonymous","disabled","stale-before-start","http-error","transport","body-rejected","invalid-role","missing-email","spaced-email","null-body"]){
  const calls=[];
  const p=await load(mode==="disabled"?patched:enabled,testOrigin,async(u,o)=>{
    calls.push(new URL(u).pathname);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
    if(mode==="transport")throw Error("synthetic transport outage");
    return {ok:mode!=="http-error",json:async()=>{
      if(mode==="body-rejected")throw Error("synthetic malformed body");
      if(mode==="null-body")return null;
      if(mode==="missing-email")return {role:"admin"};
      if(mode==="spaced-email")return identity("admin"," "+email);
      return identity(mode==="invalid-role"?"owner":"admin");
    }};
  });
  if(mode!=="anonymous")seed(p,"admin",legacyEmail);
  const n=navEffect46(p);if(mode==="stale-before-start")p.a.storeToken("new-synthetic-token");
  n.run();await tick();await tick();expectProjection46(n.project(),null);assert.deepEqual(n.events,[]);
  assert.deepEqual(calls,["anonymous","disabled","stale-before-start"].includes(mode)?[]:["/me"]);repair++;
  if(!["anonymous","stale-before-start"].includes(mode)){
    // An unverified current token remains safely clearable.
    n.logout();assert.equal(p.a.getToken(),null);assert.deepEqual(n.nav,["/"]);repair++;
  }
}
for(const timing of ["response","body"]){
  for(const mode of ["logout","replacement","aba","cross-tab-replacement","cross-tab-aba","cross-tab-clear","unmounted"]){
    const d=deferred(),calls=[];
    const p=await load(enabled,testOrigin,async(u,o)=>{
      calls.push(new URL(u).pathname);assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
      return timing==="response"?d.promise:{ok:true,json:()=>d.promise};
    });
    seed(p,"admin",legacyEmail);const n=navEffect46(p);n.run();await tick();
    if(mode==="logout")p.a.logout();
    if(mode==="replacement")p.a.storeToken("new-synthetic-token");
    if(mode==="aba"){const t=p.a.getToken();p.a.logout();p.a.storeToken(t);}
    if(mode==="cross-tab-replacement")p.dispatchStorage("access_token","new-synthetic-token");
    if(mode==="cross-tab-aba"){const t=p.a.getToken();p.dispatchStorage("access_token","new-synthetic-token");p.dispatchStorage("access_token",t);}
    if(mode==="cross-tab-clear")p.dispatchStorage(null,null);
    if(mode==="unmounted")n.cancel();
    const result=identity("admin");
    d.resolve(timing==="response"?{ok:true,json:async()=>result}:result);
    await tick();await tick();
    assert.deepEqual(n.events,[]);expectProjection46(n.project(),null);assert.deepEqual(calls,["/me"]);repair++;
    if(mode!=="unmounted"){
      const after=p.a.getToken();n.logout();
      assert.equal(p.a.getToken(),after);assert.deepEqual(n.nav,[]);repair++;
    }
  }
}
{
  // Exercise actual navigation callbacks against observed local config:
  // normal hash and direct routes still work, stale callbacks and delayed
  // scroll never act on another principal.
  const child=navConfig46.PUBLIC_NAV.find(g=>g.label==="Printable Papers").children.find(c=>c.to==="#maths-sets");
  const direct=navConfig46.PUBLIC_NAV.find(g=>g.label==="Printable Papers").children.find(c=>c.to==="/printable-papers");
  const p=await load(patched);seed(p,"student",email);const n=navEffect46(p);
  n.child(direct);n.child(child);
  assert.deepEqual(n.nav,["/printable-papers","/printable-papers#maths-sets"]);
  assert.deepEqual(n.dropdown,[null,null]);assert.deepEqual(n.mobile,[false,false]);
  assert.equal(n.timers.length,1);n.timers[0]();
  assert.deepEqual(plain(n.scroll),[["maths-sets",{behavior:"smooth",block:"start"}]]);repair++;
  n.child(child);assert.equal(n.timers.length,2);
  p.dispatchStorage("access_token","replacement-synthetic-token");
  n.timers[1]();n.child(direct);n.logout();
  assert.equal(n.scroll.length,1);assert.equal(n.nav.length,3);assert.equal(p.a.getToken(),"replacement-synthetic-token");repair++;
  // A genuinely anonymous public navigation link remains usable and does
  // not attempt an account action.
  const anonymous=await load(patched);const anon=navEffect46(anonymous);
  anon.child(direct);anon.child(child);anon.timers[0]();anon.logout();
  assert.deepEqual(anon.nav,["/printable-papers","/printable-papers#maths-sets"]);assert.equal(anon.scroll.length,1);repair++;
}
{
  const src=patched[navbarPath46];
  assert.ok(src.includes("useSyncExternalStore(subscribeSessionRevision, getSessionRevision, getSessionRevision)")&&src.includes("<NavbarContent key={revision} revision={revision} />"));
  assert.ok(src.includes('useState<"student" | "teacher" | "admin" | null>(null)'));
  assert.ok(src.includes("verifyUatSessionIdentity(token, fetchMe, current)")&&src.includes("if (current() && identity)"));
  assert.equal((src.match(/\{isLoggedIn && isAdminUser && \(/g)||[]).length,2);
  assert.equal((src.match(/\{hasCurrentToken \? \(/g)||[]).length,2);
  assert.equal((src.match(/to=\{isLoggedIn \? "\/dashboard" : "\/login"\}/g)||[]).length,2);
  assert.ok(!/isAdmin\(|getUserRole\(|getUserEmail\(|localStorage|sessionStorage|\/account\?tab=register|to="\/account"|window\.open|\bfetch\(/.test(src));
  assert.ok(patched["src/components/layouts/ProductLayout.tsx"].includes("<Navbar />"));
  assert.ok(patched["src/App.tsx"].includes('path="/admin" element={<Admin />}')&&patched["src/App.tsx"].includes('path="/login" element={<Login />}'));
  repair++;
}

// Home entry must not promise a subject preview or use an unverified token
// to route to a protected or self-service identity action. The existing
// grant-checked hub and static subject-local catalogue own access decisions.
const homeEntryPath47="src/components/PrintablePapersPreview.tsx";
function homeCards47(src){
  const text=src[homeEntryPath47],start=text.indexOf("type PracticeCard ="),end=text.indexOf("const PrintablePapersPreview",start);
  assert.ok(start>=0&&end>start);
  return plain(vm.runInNewContext(stripTypeScriptTypes(text.slice(start,end))+"\ncards"));
}
{
  const old=homeCards47(original),fixed=homeCards47(patched);
  assert.equal(old.length,5);assert.equal(fixed.length,5);
  for(const card of old.filter(c=>c.title!=="Verbal Reasoning")){
    assert.match(card.previewTo,/^\/practice\/session\/[a-z]+\?mode=preview$/);baseline++;
  }
  for(const [role,token] of [["anonymous",null],["student","synthetic-student"],["teacher","synthetic-teacher"],["admin","synthetic-admin"]]){
    const p=await load(original);if(token){p.a.storeToken(token);p.b.storeUserRole(role);}
    const text=original[homeEntryPath47],a=text.indexOf("  const handleViewPapers ="),b=text.indexOf("\n\n  return (",a),calls=[];
    assert.ok(a>=0&&b>a);
    const handler=vm.runInNewContext(stripTypeScriptTypes(text.slice(a,b))+"\nhandleViewPapers",
      {isAuthenticated:p.a.isAuthenticated,navigate:x=>calls.push(x)});
    handler("/printable-papers/maths");
    assert.deepEqual(calls,token?["/printable-papers/maths"]:["/account?tab=register"]);baseline++;
    if(token){
      handler("https://synthetic.example.invalid/checkout");
      assert.equal(calls.at(-1),"https://synthetic.example.invalid/checkout");baseline++;
    }
  }
  const expected=[
    ["Maths","/practice","/printable-papers/maths"],
    ["Words","/practice",undefined],
    ["Spelling","/practice",undefined],
    ["Comprehension","/practice","/printable-papers/comprehension"],
    ["Verbal Reasoning",undefined,"/printable-papers/verbal-reasoning"],
  ];
  const catalogue=await checkoutEnv45(patched,"anonymous");
  for(const [i,card] of fixed.entries()){
    assert.deepEqual([card.title,card.practiceTo,card.papersTo],expected[i]);
    assert.equal(card.title,old[i].title);assert.equal(card.imageSrc,old[i].imageSrc);
    assert.ok(card.practiceTo||card.papersTo);
    assert.equal(card.previewTo,undefined);repair++;
    if(card.papersTo){
      const slug=card.papersTo.slice("/printable-papers/".length);
      assert.equal(catalogue.catalogue.subjectPacks.filter(x=>x.slug===slug).length,1);repair++;
    }
  }
  const src=patched[homeEntryPath47];
  assert.ok(src.includes("{card.practiceTo && (")&&src.includes("<Link to={card.practiceTo}>")&&src.includes("Open practice hub"));
  assert.ok(src.includes("{card.papersTo && (")&&src.includes("<Link to={card.papersTo}>")&&src.includes("View catalogue"));
  assert.ok(src.includes("purchases and delivery are not enabled"));
  assert.ok(!/isAuthenticated|useNavigate|handleViewPapers|onClick=|\/practice\/session|mode=preview|\/account|register|gumroad|window\.open|\bfetch\(|apiFetch|instant feedback|>\s*Preview\s*</.test(src));repair++;
  const app=patched["src/App.tsx"];
  assert.ok(patched["src/pages/Index.tsx"].includes("<PrintablePapersPreview />")&&app.includes('path="/" element={<Index />}'));
  assert.ok(app.includes('path="/practice" element={<PracticeHub />}')&&app.includes('path="/printable-papers/:subject" element={<PrintablePapersSubject />}'));
  assert.ok(patched["src/pages/PracticeHub.tsx"].includes("verifyUatSessionIdentity(token, fetchMe, current)")&&patched["src/pages/PracticeHub.tsx"].includes("readModuleGrants(await response.json())"));
  assert.ok(patched["src/pages/PrintablePapersSubject.tsx"].includes("Purchases disabled in UAT")&&patched["src/pages/PrintablePapersSubject.tsx"].includes("p.slug === subject"));repair++;
}
// Same-token, same-revision overlapping identity responses must not restore
// a previously denied role or keep queued work after a contradictory identity.
// Four defects were separately reproduced on the preceding staged blob.
for (const [earlier,later] of [["admin","student"],["student","admin"],["teacher","student"],["admin","teacher"]]) {
  for(const order of ["older-first","newer-first"]){
    const p=await load(patched);seed(p);const token=p.a.getToken(),rev=p.a.getSessionRevision();
    const older=deferred(),newer=deferred();
    const first=p.b.verifyUatSessionIdentity(token,()=>older.promise);
    const second=p.b.verifyUatSessionIdentity(token,()=>newer.promise);
    const firstRole=order==="older-first"?earlier:later;
    if(order==="older-first"){older.resolve(identity(earlier));assert.equal((await first)?.role,earlier);}
    else{newer.resolve(identity(later));assert.equal((await second)?.role,later);}
    const guard=p.a.bindUatSession(token,rev);
    assert.equal(p.b.isAdmin(),firstRole==="admin");
    if(order==="older-first"){newer.resolve(identity(later));assert.equal(await second,null);}
    else{older.resolve(identity(earlier));assert.equal(await first,null);}
    assertCleared(p);assert.equal(guard.isCurrent(),false);repair++;
  }
}
for(const role of ["student","teacher","admin"]){
  // Ordinary concurrent equal identities remain valid; no spurious logout.
  for(const order of ["older-first","newer-first"]){
    const p=await load(patched);seed(p);const token=p.a.getToken(),rev=p.a.getSessionRevision();
    const a=deferred(),b=deferred();
    const first=p.b.verifyUatSessionIdentity(token,()=>a.promise),second=p.b.verifyUatSessionIdentity(token,()=>b.promise);
    if(order==="older-first"){a.resolve(identity(role));assert.equal((await first)?.role,role);b.resolve(identity(role));assert.equal((await second)?.role,role);}
    else{b.resolve(identity(role));assert.equal((await second)?.role,role);a.resolve(identity(role));assert.equal((await first)?.role,role);}
    assert.equal(p.a.getToken(),token);assert.equal(p.a.getSessionRevision(),rev);assert.equal(p.b.isAdmin(),role==="admin");repair++;
  }
  // Later valid proof wins against an older failed request; the old error
  // must neither clear the new identity nor return its own/unknown role.
  const p=await load(patched);seed(p);const token=p.a.getToken(),a=deferred();
  const first=p.b.verifyUatSessionIdentity(token,()=>a.promise);
  assert.equal((await p.b.verifyUatSessionIdentity(token,async()=>identity(role)))?.role,role);
  a.reject(new Error("older synthetic outage"));assert.equal((await first)?.role,role);
  assert.equal(p.a.getToken(),token);assert.equal(p.b.isAdmin(),role==="admin");repair++;
}
// Latest denial before any successful proof: do not activate an older admin.
for(const denial of [fail,async()=>null,async()=>identity("owner")]){
  const p=await load(patched);seed(p);const token=p.a.getToken(),d=deferred();
  const stale=p.b.verifyAdminSession(token,()=>d.promise);
  assert.equal(await p.b.verifyAdminSession(token,denial),false);
  d.resolve(identity("admin"));assert.equal(await stale,false);assert.equal(p.b.isAdmin(),false);
  assert.equal(p.b.getUserRole(),null);repair++;
}
// An already verified role or principal is immutable within this token
// lifetime; a contradiction or newest failure invalidates all old work.
for(const next of [async()=>identity("student"),async()=>identity("admin","different@example.invalid"),fail]){
  const p=await load(patched);seed(p);const token=p.a.getToken(),rev=p.a.getSessionRevision();
  assert.equal(await p.b.verifyAdminSession(token,async()=>identity("admin")),true);
  const guard=p.b.bindVerifiedAdminSession(token,rev);assert.equal(guard.isCurrent(),true);
  const pending=deferred(),obsolete=p.b.verifyAdminSession(token,()=>pending.promise);
  assert.equal(await p.b.verifyAdminSession(token,next),false);assertCleared(p);
  pending.resolve(identity("admin"));assert.equal(await obsolete,false);
  assert.equal(guard.isCurrent(),false);assert.throws(guard.assertCurrent,/session changed/);
  p.a.storeToken(token);assert.equal(await p.b.verifyAdminSession(token,async()=>identity("admin")),true);
  assert.equal(guard.isCurrent(),false);repair++;
}
// Canceled requests cannot revoke the active verified principal.
{
  const p=await load(patched);seed(p);const token=p.a.getToken(),rev=p.a.getSessionRevision();
  assert.equal(await p.b.verifyAdminSession(token,async()=>identity("admin")),true);
  let active=true;const d=deferred();const pending=p.b.verifyUatSessionIdentity(token,()=>d.promise,()=>active);
  active=false;d.resolve(identity("student"));assert.equal(await pending,null);
  assert.equal(p.a.getSessionRevision(),rev);assert.equal(p.b.isAdmin(),true);repair++;
}
const usersActionNames = ["submitAdminReset","submitBulkReset","handleExportCSV","fetchUsers","loadAppCatalog","openAssignSheet","saveAssignments","saveBulkAssignments","toggleRole","fixAccess"];
const usersTabPerson = {email:"learner@example.invalid",name:"Synthetic learner",role:"student",apps:["spelling"],member_id:"test-member",user_id:101};
function usersTabHarness(src,p,session) {
  const page=src["src/pages/Admin.tsx"];
  const start=page.indexOf("  const closeResetModal = ");
  const end=page.indexOf("  const filtered = users.filter",start);
  assert.ok(start>=0&&end>start,"exact UsersTab handler block");
  const effects=[],downloads=[],notices=[];
  const set=name=>value=>effects.push(name);
  const c={guard:p.b.bindVerifiedAdminSession(session.token,session.revision),
    users:[usersTabPerson],selectedUserEmails:[usersTabPerson.email],resetUser:usersTabPerson,assignUser:usersTabPerson,
    resetPwd:"synthetic-only",resetConfirm:"synthetic-only",bulkResetPwd:"synthetic-only",bulkResetConfirm:"synthetic-only",
    selectedApps:["spelling"],bulkSelectedApps:["spelling"],bulkAssignMode:"add",
    API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,adminResetUserPassword:p.api.adminResetUserPassword,
    adminBulkResetUserPasswords:p.api.adminBulkResetUserPasswords,adminBulkSetUserApps:p.api.adminBulkSetUserApps,
    toast:{success:()=>notices.push("success"),error:()=>notices.push("error")},
    useCallback:fn=>fn,useEffect:()=>{},encodeURIComponent,Date,Blob,
    fmtDate:()=>"",csvCell:v=>String(v),describeApiError:()=>"synthetic error",
    URL:{createObjectURL:()=>{downloads.push("created");return "blob:synthetic";},revokeObjectURL:()=>{}},
    document:{createElement:()=>({click:()=>downloads.push("clicked")})},
  };
  for(const name of ["ResetUser","ResetPwd","ResetConfirm","ResetError","Resetting","BulkResetOpen","BulkResetPwd","BulkResetConfirm","BulkResetError","BulkResetting","BulkAssignOpen","BulkSelectedApps","BulkAssignSaving","BulkAssignMode","SelectedUserEmails","Loading","Error","Users","AssignUser","SelectedApps","LoadingAssignments","SavingAssignments","LoadingCatalog","AppCatalog","TogglingEmail","FixingEmail"]){
    c["set"+name]=set(name);
  }
  const actions=vm.runInNewContext(stripTypeScriptTypes(page.slice(start,end)+"\n({"+usersActionNames.join(",")+"})"),c);
  return {actions,effects,downloads,notices};
}
async function usersAdmin(p) {
  seed(p);
  assert.equal(await p.b.verifyAdminSession(p.a.getToken(),async()=>identity("admin")),true);
  return {token:p.a.getToken(),revision:p.a.getSessionRevision()};
}
function usersInvoke(h,name) {
  return ["openAssignSheet","toggleRole","fixAccess"].includes(name)?h.actions[name](usersTabPerson):h.actions[name]();
}

// Users & Entitlements was embedded behind a verified parent render, but its
// callbacks could survive the old view until the new session remounted. Keep
// its exact existing API payloads while binding every operation to the proof.
{
  const page=patched["src/pages/Admin.tsx"];
  assert.ok(page.includes("<UsersTab session={verified} />"));
  assert.ok(page.includes("useMemo(() => bindVerifiedAdminSession(session.token, session.revision),"));
  assert.ok(page.includes("[session.token, session.revision]"));
}
async function usersRevoke(p,mode,session) {
  if(mode==="logout")p.a.logout();
  else if(mode==="quarantine"){
    p.storage.removeItem=()=>{throw Error("synthetic blocked storage");};
    assert.throws(()=>p.a.logout(),/blocked storage/);
  }else if(mode==="same-token-ABA"){
    p.dispatchStorage("access_token","other-synthetic-token");
    p.dispatchStorage("access_token",session.token);
    assert.equal(await p.b.verifyAdminSession(session.token,async()=>identity("admin")),true);
  }else{
    p.a.storeToken("replacement-synthetic-token");
    assert.equal((await p.b.verifyUatSessionIdentity(p.a.getToken(),async()=>identity(mode))).role,mode);
  }
  assert.equal(p.b.bindVerifiedAdminSession(session.token,session.revision).isCurrent(),false);
}
for(const mode of ["admin","student","teacher","logout","quarantine","same-token-ABA"]){
  const p=await load(future,origin,()=>assert.fail("stale admin work must not send requests"));
  const session=await usersAdmin(p),h=usersTabHarness(patched,p,session);
  await usersRevoke(p,mode,session);
  for(const name of usersActionNames){
    await usersInvoke(h,name);
    assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);assert.deepEqual(h.downloads,[]);
    repair++;
  }
}

// Current verified admin behavior must preserve the exact existing request
// payloads. Compare the original handlers and patched handlers on the same
// synthetic transport, without contacting any real account or database.
for(const name of usersActionNames){
  const observations=[];
  for(const src of [original,patched]){
    const calls=[];
    const p=await load(future,origin,async(target,o)=>{
      calls.push([target,o.method??"GET",o.body??null,new Headers(o.headers).get("Authorization")]);
      return {ok:true,json:async()=>({users:[usersTabPerson],apps:["spelling"]})};
    });
    const h=usersTabHarness(src,p,await usersAdmin(p));
    await usersInvoke(h,name);await tick();
    assert.ok(calls.every(c=>c[3]==="Bearer old-synthetic-token"));
    assert.deepEqual(h.notices.filter(x=>x==="error"),[]);
    observations.push({calls,downloads:h.downloads,effects:h.effects,notices:h.notices});
  }
  assert.deepEqual(observations[0],observations[1]);
  if(name==="handleExportCSV")assert.deepEqual(observations[1].downloads,["created","clicked"]);
  else assert.equal(observations[1].calls.length,name==="fixAccess"?2:1);
  repair++;
}

// Any in-flight first operation might have reached the server. Suppress stale
// UI delivery, errors, success notices and follow-up requests, not a fictional
// rollback. Repeat for both successful and failed transport responses.
for(const name of usersActionNames.filter(n=>n!=="handleExportCSV")){
  for(const outcome of ["success","failure"]){
    const d=deferred(),calls=[];
    const p=await load(future,origin,async(target,o)=>{
      calls.push([target,new Headers(o.headers).get("Authorization")]);
      assert.equal(calls.length,1,"no second call using replacement admin");
      return d.promise;
    });
    const session=await usersAdmin(p),h=usersTabHarness(patched,p,session);
    const active=usersInvoke(h,name);
    assert.equal(calls.length,1);assert.equal(calls[0][1],"Bearer old-synthetic-token");
    const count=h.effects.length;
    await usersRevoke(p,"admin",session);
    if(outcome==="success")d.resolve({ok:true,json:async()=>({users:[usersTabPerson],apps:["spelling"]})});
    else d.reject(Error("synthetic outage"));
    await active;await tick();
    assert.equal(calls.length,1);assert.equal(h.effects.length,count);
    assert.deepEqual(h.notices,[]);assert.deepEqual(h.downloads,[]);
    repair++;
  }
}

// A response can arrive while a different account takes over before its
// asynchronous JSON body resolves. Cover all three read paths and error body.
for(const name of ["fetchUsers","loadAppCatalog","openAssignSheet","saveAssignments"]){
  const d=deferred();let bodies=0,calls=0;
  const p=await load(future,origin,async()=>{
    calls++;return {ok:name!=="saveAssignments",json:()=>{bodies++;return d.promise;}};
  });
  const session=await usersAdmin(p),h=usersTabHarness(patched,p,session);
  const active=usersInvoke(h,name);await tick();assert.equal(bodies,1);
  const count=h.effects.length;
  await usersRevoke(p,"same-token-ABA",session);
  d.resolve({users:[usersTabPerson],apps:["spelling"],detail:"synthetic error"});
  await active;await tick();
  assert.equal(calls,1);assert.equal(h.effects.length,count);assert.deepEqual(h.notices,[]);
  repair++;
}

const curriculumPath="src/components/admin/CurriculumAdminTab.tsx";
const curriculumActions=["handleSaveAnswer","handleSaveMathQuestion","handleSaveLessonMeta"];
function curriculumHarness(src,p,session,module="spelling",lessonId=1,ready=true) {
  const page=src[curriculumPath];
  const start=page.indexOf("  async function handleSaveAnswer(");
  const end=page.indexOf('\n  return (\n    <div className="space-y-6">',start);
  assert.ok(start>=0&&end>start,"exact curriculum action block");
  const effects=[],notices=[],readEffects=[];
  const item={item_id:101,prompt:"Synthetic security-test prompt",answer:"original"};
  const snapshot={lesson_id:lessonId,lesson_name:"Synthetic lesson",items:[item]};
  const lessonScope={module,lessonId},lessonScopeRef={current:lessonScope},moduleScope={module},moduleScopeRef={current:moduleScope},mountedRef={current:true};
  const guard=p.b.bindVerifiedAdminSession(session.token,session.revision);
  const state={LessonContent:snapshot,AnswerDrafts:{101:"edited answer"},MathDrafts:{101:{options:{A:"edited answer",B:"b",C:"c",D:"d",E:"e"},correct_option:"A"}},LessonMetaDrafts:{[module]:{lesson_name:"edited name",display_name:"edited display"}},Lessons:{[module]:[{lesson_id:lessonId,lesson_name:"old name"}]}};
  const c={guard,lessonScope,lessonScopeRef,moduleScope,moduleScopeRef,mountedRef,activeModule:module,activeSelectedLessonId:lessonId,activeSelectedLesson:{lesson_id:lessonId},lessonContent:snapshot,contentScope:ready?lessonScope:null,metaScope:ready?lessonScope:null,
    answerDrafts:state.AnswerDrafts,mathDrafts:state.MathDrafts,lessonMetaDrafts:state.LessonMetaDrafts,selectedLessonIds:{[module]:lessonId},
    API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,toast:{success:v=>notices.push("success"),error:v=>notices.push("error")},
    MODULE_LABELS:{spelling:"Spelling",words:"Words",maths:"Maths"},useEffect:fn=>readEffects.push(fn),
  };
  for(const name of ["LessonContent","AnswerDrafts","MathDrafts","LessonMetaDrafts","Lessons","SavingItemId","SavingLessonMeta","Modules","LoadingModules","Courses","SelectedLessonIds","LoadingLessons","ContentScope","MetaScope","LoadingLessonContent"]){
    c["set"+name]=v=>{effects.push(name);state[name]=typeof v==="function"?v(state[name]):v;};
  }
  const guardStart=page.indexOf("  const isMountedSession = ");
  let code=page.slice(start,end), names=curriculumActions;
  if(guardStart>=0){
    const readStart=page.indexOf("async function getJson<T>");
    const readEnd=page.indexOf("type LessonScope",readStart);
    assert.ok(readStart>=0&&readEnd>readStart);
    code=page.slice(readStart,readEnd)+page.slice(guardStart,end);
    names=[...curriculumActions,"refreshModules","refreshActiveModuleData","hasCurrentContent","hasCurrentMeta"];
  }
  const actions=vm.runInNewContext(stripTypeScriptTypes(code+"\n({"+names.join(",")+"})"),c);
  return {actions,state,effects,notices,lessonScope,lessonScopeRef,moduleScope,moduleScopeRef,mountedRef,readEffects,context:c};
}
function curriculumInvoke(h,name) {
  return h.actions[name](name==="handleSaveLessonMeta"?h.context.activeModule:101);
}
function curriculumResponse(name) {
  return {ok:true,json:async()=>({data:name==="handleSaveLessonMeta"?{lesson_id:1,lesson_name:"updated name",display_name:"updated display"}:{item_id:101,answer:"updated answer",options:{A:"updated answer"},correct_option:"A"}})};
}
const originalCurriculum=readFileSync(resolve(process.argv[2],curriculumPath),"utf8");
const curriculumOriginal={...original,[curriculumPath]:originalCurriculum};
for(const name of curriculumActions){
  const calls=[];
  const p=await load(future,origin,async(target,o)=>{
    calls.push([target,new Headers(o.headers).get("Authorization")]);return curriculumResponse(name);
  });
  const session=await usersAdmin(p),h=curriculumHarness(curriculumOriginal,p,session,name==="handleSaveMathQuestion"?"maths":"spelling");
  await usersRevoke(p,"admin",session);
  await curriculumInvoke(h,name);
  assert.equal(calls.length,1);
  assert.equal(calls[0][1],"Bearer replacement-synthetic-token");
  baseline++;
}
for(const module of ["words","spelling"]){
  const d=deferred(),calls=[];
  const p=await load(future,origin,async(target,o)=>{calls.push(target);return d.promise;});
  const session=await usersAdmin(p),h=curriculumHarness(curriculumOriginal,p,session);
  const pending=curriculumInvoke(h,"handleSaveAnswer");
  assert.equal(calls.length,1);
  h.lessonScopeRef.current={module,lessonId:2};
  h.state.LessonContent={lesson_id:2,items:[{item_id:101,answer:"distinct answer"}]};
  h.state.AnswerDrafts={101:"distinct draft"};
  d.resolve(curriculumResponse("handleSaveAnswer"));
  await pending;
  assert.equal(h.state.LessonContent.items[0].answer,"updated answer");
  assert.equal(h.state.AnswerDrafts[101],"updated answer");
  baseline++;
}
const curr=patched[curriculumPath];
assert.match(patched["src/pages/Admin.tsx"],/<CurriculumAdminTab key=\{verified.revision\} session=\{verified\}/);
assert.match(curr,/useLayoutEffect\(\(\) => \{\n    lessonScopeRef.current = lessonScope;/);
assert.match(curr,/useLayoutEffect\(\(\) => \{\n    moduleScopeRef.current = moduleScope;/);
assert.match(curr,/contentScope !== lessonScope \|\| !lessonContent/);
assert.match(curr,/metaScope !== lessonScope/);
assert.match(curr,/orderedModules.filter\(\(module\) => module === activeModule\)/);
repair+=6;

for(const name of curriculumActions){
  const module=name==="handleSaveMathQuestion"?"maths":"spelling";
  for(const mode of ["admin","student","teacher","logout","quarantine","same-token-ABA"]){
    const p=await load(future,origin,()=>assert.fail("stale curriculum admin must not send requests"));
    const session=await usersAdmin(p),h=curriculumHarness(patched,p,session,module);
    await usersRevoke(p,mode,session);
    await curriculumInvoke(h,name);
    assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);
    repair++;
  }
  for(const mode of ["subject","lesson","same-id-ABA","unmount","unready"]){
    const p=await load(future,origin,()=>assert.fail("stale curriculum scope must not send requests"));
    const session=await usersAdmin(p),h=curriculumHarness(patched,p,session,module,1,mode!=="unready");
    if(mode==="unmount")h.mountedRef.current=false;
    else if(mode!=="unready")h.lessonScopeRef.current={module:mode==="subject"?"words":module,lessonId:mode==="lesson"?2:1};
    await curriculumInvoke(h,name);
    assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);
    repair++;
  }
  // Current scope retains exact legacy method, URL, body and bearer.
  {
    const results=[];
    for(const src of [curriculumOriginal,patched]){
      const calls=[];
      const p=await load(future,origin,async(target,o)=>{
        calls.push([target,o.method,o.body,new Headers(o.headers).get("Authorization")]);return curriculumResponse(name);
      });
      const session=await usersAdmin(p),h=curriculumHarness(src,p,session,module);
      await curriculumInvoke(h,name);
      assert.equal(calls.length,1);assert.equal(calls[0][1],"PATCH");assert.deepEqual(h.notices,["success"]);
      results.push(calls);
    }
    assert.deepEqual(results[0],results[1]);repair++;
  }
  // Request already sent: reject stale response, error, and delayed JSON delivery.
  for(const transition of ["subject","lesson","same-id-ABA","unmount","admin","same-token-ABA"]){
    for(const phase of ["transport-success","transport-error","body"]){
      const d=deferred();let calls=0,bodies=0;
      const p=await load(future,origin,async(target,o)=>{
        assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
        calls++;
        return phase==="body"?{ok:true,json:()=>{bodies++;return d.promise;}}:d.promise;
      });
      const session=await usersAdmin(p),h=curriculumHarness(patched,p,session,module);
      const pending=curriculumInvoke(h,name);
      assert.equal(calls,1);await tick();if(phase==="body")assert.equal(bodies,1);
      const count=h.effects.length;
      if(transition==="admin"||transition==="same-token-ABA")await usersRevoke(p,transition,session);
      else if(transition==="unmount")h.mountedRef.current=false;
      else h.lessonScopeRef.current={module:transition==="subject"?"words":module,lessonId:transition==="lesson"?2:1};
      h.state.LessonContent={lesson_id:2,items:[{item_id:101,answer:"distinct answer"}]};
      h.state.AnswerDrafts={101:"distinct draft"};
      if(phase==="transport-error")d.reject(Error("synthetic transport error"));
      else if(phase==="body")d.resolve(await curriculumResponse(name).json());
      else d.resolve(curriculumResponse(name));
      await pending;
      assert.equal(calls,1);assert.equal(h.effects.length,count);assert.deepEqual(h.notices,[]);
      assert.equal(h.state.LessonContent.items[0].answer,"distinct answer");assert.equal(h.state.AnswerDrafts[101],"distinct draft");
      repair++;
    }
  }
  // Wrong returned item/lesson ID must not be used, even under current session.
  {
    const p=await load(future,origin,async()=>({ok:true,json:async()=>({data:{lesson_id:999,item_id:999,answer:"wrong",lesson_name:"wrong"}})}));
    const session=await usersAdmin(p),h=curriculumHarness(patched,p,session,module);
    await curriculumInvoke(h,name);
    assert.deepEqual(h.effects,name==="handleSaveLessonMeta"?["SavingLessonMeta","SavingLessonMeta"]:["SavingItemId","SavingItemId"]);
    assert.deepEqual(h.notices,["error"]);repair++;
  }
}
for(const [name,module,arg] of [["handleSaveAnswer","maths",101],["handleSaveMathQuestion","words",101],["handleSaveAnswer","spelling",999],["handleSaveMathQuestion","maths",999],["handleSaveLessonMeta","words","spelling"]]){
  const p=await load(future,origin,()=>assert.fail("wrong subject/item"));
  const session=await usersAdmin(p),h=curriculumHarness(patched,p,session,module);
  await h.actions[name](arg);assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);repair++;
}

// Read continuation guards execute the real component effect and read helper.
for(const effect of ["overview","structure","content"]){
  const effectName={overview:0,structure:1,content:2}[effect];
  for(const outcome of ["success","failure","body"]){
    for(const change of ["admin","unmount",...(effect==="overview"?[]:["subject","ABA"])]){
      const d=deferred();let calls=0,bodies=0;
      const p=await load(future,origin,async(target,o)=>{
        calls++;assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
        return outcome==="body"?{ok:true,json:()=>{bodies++;return d.promise;}}:d.promise;
      });
      const session=await usersAdmin(p),h=curriculumHarness(patched,p,session);
      assert.equal(h.readEffects.length,4);
      h.readEffects[effectName]();await tick();
      assert.equal(calls,effect==="structure"?2:1);if(outcome==="body")assert.equal(bodies,calls);
      const count=h.effects.length;
      if(change==="admin")await usersRevoke(p,"admin",session);
      else if(change==="unmount")h.mountedRef.current=false;
      else {h.moduleScopeRef.current={module:change==="subject"?"words":"spelling"};h.lessonScopeRef.current={module:change==="subject"?"words":"spelling",lessonId:1};}
      const data=effect==="content"?{lesson_id:1,items:[]}:[{lesson_id:1}];
      if(outcome==="failure")d.reject(Error("synthetic error"));
      else if(outcome==="body")d.resolve({data});else d.resolve({ok:true,json:async()=>({data})});
      await tick();await tick();
      assert.equal(h.effects.length,count);assert.deepEqual(h.notices,[]);repair++;
    }
  }
}
for(const correct of [true,false]){
  const p=await load(future,origin,async()=>({ok:true,json:async()=>({data:{lesson_id:correct?1:2,items:[{item_id:101,answer:"read answer"}]}})}));
  const session=await usersAdmin(p),h=curriculumHarness(patched,p,session);
  h.readEffects[2]();await tick();await tick();
  assert.equal(h.state.ContentScope===h.lessonScope,correct);
  if(correct)assert.equal(h.state.AnswerDrafts[101],"read answer");
  else {assert.equal(h.state.LessonContent,null);assert.deepEqual(h.notices,["error"]);}
  repair++;
}

const ingestionPath="src/components/admin/ContentIngestionTab.tsx";
const ingestionCards=["MathsIngestionCard","ComprehensionIngestionCard","VerbalReasoningReviewedCsvCard","VerbalReasoningAnswerCsvCard","EnglishPaperAnswerCsvCard","BrandingGenerationCard"];
function ingestionHarness(src,p,session,name,options={}){
  const page=src[ingestionPath];
  const start=page.indexOf("const "+name+" = ");
  assert.ok(start>=0);
  const end=page.indexOf("\n  return (\n",start);
  assert.ok(end>start);
  const card=page.slice(start,end);
  const effects=[],notices=[],downloads=[],readEffects=[],cleanups=[];
  const selectedFile=new File(["synthetic security regression only"],"test.csv",{type:"text/csv"});
  const sourcePdf=new File(["synthetic security regression only"],"test.pdf",{type:"application/pdf"});
  const state={Result:{file_url:options.fileUrl??origin+"/test.pdf",status:"success"}};
  const guardStart=page.indexOf("function useAdminIngestionGuard(");
  const isPatched=guardStart>=0;
  const c={session,bindVerifiedAdminSession:p.b.bindVerifiedAdminSession,
    useMemo:fn=>fn(),useRef:x=>({current:x}),useLayoutEffect:fn=>cleanups.push(fn()),useEffect:fn=>readEffects.push(fn),
    API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,FormData,File,URL,Blob,
    paperCode:"sample-security-id",file:selectedFile,title:"synthetic test title",subtitle:"synthetic subtitle",paperType:"vr",sourcePdf,result:state.Result,
    toast:{success:v=>notices.push("success"),error:v=>notices.push("error")},
    document:{createElement:()=>({click:()=>downloads.push("click"),remove:()=>{}}),body:{appendChild:()=>{}}},
    window:{URL:{createObjectURL:()=>{downloads.push("object");return "blob:synthetic";},revokeObjectURL:()=>downloads.push("revoked")}},
  };
  if(options.noFile)c.file=null;
  for(const n of ["UploadStatus","Uploading","Papers","LoadingPapers","Status","Result","Generating","Downloading"]){
    c["set"+n]=v=>{effects.push(n);state[n]=v;};
  }
  const action=name==="BrandingGenerationCard"?"handleGenerate":"handleUpload";
  const codeStart=card.indexOf("  const validateFile = ");
  const handlerStart=card.indexOf("  const "+action+" = ");
  let code=card.slice(codeStart>=0?codeStart:handlerStart);
  let names=[action];
  const effectStart=card.indexOf("  useEffect(");
  if(effectStart>=0)code=card.slice(effectStart,codeStart)+code;
  if(isPatched){
    const guardEnd=page.indexOf("const downloadCsvTemplate",guardStart);
    assert.ok(guardEnd>guardStart);
    code=page.slice(guardStart,guardEnd)+"\nconst isCurrent=useAdminIngestionGuard(session);\n"+code;
    if(name==="BrandingGenerationCard")names.push("handleDownload");
  }
  const ctx=vm.createContext(c);
  const actions=vm.runInContext(stripTypeScriptTypes(code+"\n({"+names.join(",")+"})"),ctx,{
    importModuleDynamically:async(specifier)=>{
      assert.equal(specifier,"@/lib/printableErrors");
      const map=await (options.errorMapper??Promise.resolve((message,fallback)=>fallback));
      const m=new vm.SyntheticModule(["mapAdminError"],function(){this.setExport("mapAdminError",map);},{context:ctx});
      await m.link(()=>{throw Error("unexpected import");});await m.evaluate();return m;
    }
  });
  return {actions,action,effects,notices,downloads,state,readEffects,unmount:()=>{for(const cleanup of cleanups)cleanup?.();}};
}
function ingestionOK(name){
  return {ok:true,json:async()=>name==="BrandingGenerationCard"?{file_url:origin+"/test.pdf",status:"success"}:{rows:1,questions_processed:1,answers_inserted:1}};
}
const originalIngestion=readFileSync(resolve(process.argv[2],ingestionPath),"utf8");
const ingestionOriginal={...original,[ingestionPath]:originalIngestion};
for(const name of ingestionCards){
  const calls=[];
  const p=await load(future,origin,async(target,o)=>{calls.push([target,new Headers(o.headers).get("Authorization")]);return ingestionOK(name);});
  const session=await usersAdmin(p),h=ingestionHarness(ingestionOriginal,p,session,name);
  await usersRevoke(p,"admin",session);
  await h.actions[h.action]();
  assert.equal(calls.length,1);assert.equal(calls[0][1],"Bearer replacement-synthetic-token");
  baseline++;
}
for(const name of ["MathsIngestionCard","VerbalReasoningAnswerCsvCard","EnglishPaperAnswerCsvCard"]){
  const calls=[];
  const p=await load(future,origin,async(target,o)=>{calls.push([target,new Headers(o.headers).get("Authorization")]);return {ok:true,json:async()=>[]};});
  const session=await usersAdmin(p),h=ingestionHarness(ingestionOriginal,p,session,name);
  await usersRevoke(p,"admin",session);
  h.readEffects[0]();await tick();await tick();
  assert.equal(calls.length,1);assert.equal(calls[0][1],"Bearer replacement-synthetic-token");baseline++;
}
{
  const d=deferred();
  const p=await load(future,origin,async()=>({ok:true,json:()=>d.promise}));
  const session=await usersAdmin(p),h=ingestionHarness(ingestionOriginal,p,session,"BrandingGenerationCard");
  const pending=h.actions[h.action]();await tick();await usersRevoke(p,"admin",session);
  d.resolve({file_url:"https://other.example.invalid/test.pdf",status:"success"});await pending;
  assert.equal(h.state.Result.file_url,"https://other.example.invalid/test.pdf");
  assert.deepEqual(h.notices,["success"]);
  assert.match(originalIngestion,/<a href=\{result.file_url\}/);
  baseline++;
}
const ingestion=patched[ingestionPath];
for(const name of ["ContentIngestionTab","BrandingGenerationTab"]){
  assert.ok(patched["src/pages/Admin.tsx"].includes("<"+name+" key={verified.revision} session={verified} />"));repair++;
}
assert.doesNotMatch(ingestion,/<a href=\{result.file_url\}/);repair++;
assert.match(ingestion,/onClick=\{handleDownload\}/);repair++;

for(const name of ingestionCards){
  for(const mode of ["admin","student","teacher","logout","quarantine","same-token-ABA","unmount"]){
    const p=await load(future,origin,()=>assert.fail("revoked file workspace must not send requests"));
    const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,name);
    if(mode==="unmount")h.unmount();else await usersRevoke(p,mode,session);
    await h.actions[h.action]();
    assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);repair++;
  }
  // Existing allowed method, URL, multipart fields and exact original bytes.
  {
    const observations=[];
    for(const src of [ingestionOriginal,patched]){
      const calls=[];
      const p=await load(future,origin,async(target,o)=>{
        const fields=[];for(const [k,v] of o.body.entries())fields.push([k,typeof v==="string"?v:[v.name,v.type,await v.text()]]);
        calls.push([target,o.method,new Headers(o.headers).get("Authorization"),fields]);return ingestionOK(name);
      });
      const session=await usersAdmin(p),h=ingestionHarness(src,p,session,name);
      await h.actions[h.action]();
      assert.equal(calls.length,1);assert.equal(calls[0][1],"POST");assert.deepEqual(h.notices,["success"]);
      observations.push(calls);
    }
    assert.deepEqual(observations[0],observations[1]);repair++;
  }
  for(const transition of ["admin","same-token-ABA","unmount"]){
    for(const phase of ["transport-success","transport-error","success-body","error-body"]){
      const d=deferred();let calls=0,bodies=0;
      const p=await load(future,origin,async(target,o)=>{
        calls++;assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
        return phase.endsWith("body")?{ok:phase==="success-body",json:()=>{bodies++;return d.promise;}}:d.promise;
      });
      const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,name);
      const pending=h.actions[h.action]();await tick();
      assert.equal(calls,1);if(phase.endsWith("body"))assert.equal(bodies,1);
      const count=h.effects.length;
      if(transition==="unmount")h.unmount();else await usersRevoke(p,transition,session);
      if(phase==="transport-error")d.reject(Error("synthetic transport error"));
      else if(phase==="transport-success")d.resolve(ingestionOK(name));
      else d.resolve(phase==="success-body"?await ingestionOK(name).json():{detail:"synthetic error"});
      await pending;
      assert.equal(calls,1);assert.equal(h.effects.length,count);assert.deepEqual(h.notices,[]);assert.deepEqual(h.downloads,[]);repair++;
    }
  }
  if(name!=="BrandingGenerationCard"){
    for(const transition of ["admin","unmount"]){
      const d=deferred(),started=deferred();
      const p=await load(future,origin,async()=>{throw Error("synthetic error");});
      const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,name,{errorMapper:{then(resolve){started.resolve();d.promise.then(resolve);}}});
      const pending=h.actions[h.action]();await started.promise;
      const count=h.effects.length;
      if(transition==="unmount")h.unmount();else await usersRevoke(p,transition,session);
      d.resolve((message,fallback)=>fallback);await pending;
      assert.equal(h.effects.length,count);assert.deepEqual(h.notices,[]);repair++;
    }
  }
}
for(const name of ["MathsIngestionCard","VerbalReasoningAnswerCsvCard","EnglishPaperAnswerCsvCard"]){
  for(const mode of ["admin","unmount","same-token-ABA"]){
    const p=await load(future,origin,()=>assert.fail("revoked catalogue effect cannot send"));
    const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,name);
    if(mode==="unmount")h.unmount();else await usersRevoke(p,mode,session);
    h.readEffects[0]();await tick();assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);repair++;
  }
  {
    const p=await load(future,origin,async()=>({ok:true,json:async()=>[{paper_code:"synthetic-id",paper_name:"Synthetic"}]}));
    const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,name);
    h.readEffects[0]();await tick();await tick();
    assert.deepEqual(h.effects,["Papers","LoadingPapers"]);assert.equal(h.state.Papers.length,1);assert.deepEqual(h.notices,[]);repair++;
  }
  for(const transition of ["admin","unmount","cleanup"]){
    for(const phase of ["transport-success","transport-error","body"]){
      const d=deferred();let calls=0,bodies=0;
      const p=await load(future,origin,async(target,o)=>{
        calls++;assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
        return phase==="body"?{ok:true,json:()=>{bodies++;return d.promise;}}:d.promise;
      });
      const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,name);
      const cleanup=h.readEffects[0]();await tick();assert.equal(calls,1);if(phase==="body")assert.equal(bodies,1);
      if(transition==="unmount")h.unmount();else if(transition==="cleanup")cleanup();else await usersRevoke(p,transition,session);
      if(phase==="transport-error")d.reject(Error("synthetic error"));else if(phase==="body")d.resolve([]);else d.resolve({ok:true,json:async()=>[]});
      await tick();await tick();
      assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);repair++;
    }
  }
}
const brandName="BrandingGenerationCard";
const invalidPdfTargets=["https://other.example.invalid/test.pdf","//other.example.invalid/test.pdf","http://isolated-uat.example.invalid/test.pdf","https://user@isolated-uat.example.invalid/test.pdf","https://isolated-uat.example.invalid/test.pdf#fragment","javascript:void(0)"];
for(const fileUrl of invalidPdfTargets){
  let requests=0;
  const p=await load(future,origin,async()=>{requests++;return {ok:true,json:async()=>({file_url:fileUrl})};});
  const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,brandName,{fileUrl});
  await h.actions.handleGenerate();assert.equal(requests,1);assert.equal(h.state.Result,null);assert.deepEqual(h.notices,["error"]);
  await h.actions.handleDownload();assert.equal(requests,1);assert.deepEqual(h.downloads,[]);repair+=2;
}
for(const mode of ["admin","student","teacher","logout","quarantine","same-token-ABA","unmount"]){
  const p=await load(future,origin,()=>assert.fail("stale PDF download must not send"));
  const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,brandName);
  if(mode==="unmount")h.unmount();else await usersRevoke(p,mode,session);
  await h.actions.handleDownload();
  assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);assert.deepEqual(h.downloads,[]);repair++;
}
function pdfResponse(type="application/pdf",ok=true,blob=()=>Promise.resolve(new Blob(["synthetic bytes"],{type}))){
  return {ok,headers:new Headers({"content-type":type}),blob};
}
for(const fileUrl of [origin+"/test.pdf","/test.pdf"]){
  const calls=[];
  const p=await load(future,origin,async(target,o)=>{calls.push([target,new Headers(o.headers).get("Authorization"),o.redirect,o.credentials]);return pdfResponse();});
  const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,brandName,{fileUrl});
  await h.actions.handleDownload();
  assert.deepEqual(calls,[[origin+"/test.pdf","Bearer old-synthetic-token","error","omit"]]);
  assert.deepEqual(h.downloads,["object","click","revoked"]);assert.deepEqual(h.notices,[]);repair++;
}
for(const type of ["text/html","application/json",""]){
  const p=await load(future,origin,async()=>pdfResponse(type,true,()=>assert.fail("non-PDF body")));
  const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,brandName);
  await h.actions.handleDownload();assert.deepEqual(h.downloads,[]);assert.deepEqual(h.notices,["error"]);repair++;
}
for(const transition of ["admin","same-token-ABA","unmount"]){
  for(const phase of ["headers","blob","error"]){
    const d=deferred();let calls=0,blobs=0;
    const p=await load(future,origin,async(target,o)=>{
      calls++;return phase==="blob"?pdfResponse("application/pdf",true,()=>{blobs++;return d.promise;}):d.promise;
    });
    const session=await usersAdmin(p),h=ingestionHarness(patched,p,session,brandName);
    const pending=h.actions.handleDownload();await tick();assert.equal(calls,1);
    if(phase==="blob")assert.equal(blobs,1);
    const count=h.effects.length;
    if(transition==="unmount")h.unmount();else await usersRevoke(p,transition,session);
    if(phase==="error")d.reject(Error("synthetic outage"));
    else if(phase==="blob")d.resolve(new Blob(["synthetic bytes"]));else d.resolve(pdfResponse());
    await pending;assert.equal(h.effects.length,count);assert.deepEqual(h.downloads,[]);assert.deepEqual(h.notices,[]);repair++;
  }
}

const managePath="src/components/admin/ManagePrintablePapersTab.tsx";
const manageActions=["fetchPapers","fetchMeta","handleViewQuestions","handleEditAnswers","saveAnswers","deletePaper"];
function manageHarness(src,p,session,subject="maths",options={}){
  const page=src[managePath];
  const helperStart=page.indexOf("const subjectLabel = "),helperEnd=page.indexOf("const toneClass = ",helperStart);
  let start=page.indexOf("  const isMountedSession = ");
  if(start<0) start=page.indexOf("  // Fetch papers (with counts");
  const end=page.indexOf("  // Status info per paper",start);
  assert.ok(helperStart>=0&&helperEnd>helperStart&&start>=0&&end>start);
  const scope={subject},paperScope={subjectScope:scope,paperCode:"same-security-id"};
  const guard=p.b.bindVerifiedAdminSession(session.token,session.revision);
  const scopeRef={current:scope},paperScopeRef={current:paperScope},mountedRef={current:true};
  const effects=[],notices=[],state={Papers:[{paper_code:"same-security-id"}],Meta:{questions:2,answers:2},Answers:["a","b"],Questions:null,PaperCode:"same-security-id"};
  const c={API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,guard,subject,paperCode:"same-security-id",papers:state.Papers,meta:state.Meta,answers:state.Answers,questions:null,
    subjectScope:scope,subjectScopeRef:scopeRef,paperScope,paperScopeRef,mountedRef,
    papersScope:options.noPapers?null:scope,metaScope:options.noMeta?null:paperScope,answerScope:options.noAnswers?null:paperScope,editingKey:true,
    answerRefs:{current:[]},useCallback:fn=>fn,useMemo:fn=>fn(),useEffect:()=>{},useLayoutEffect:()=>{},
    mapAdminError:(message,fallback)=>fallback,
    toast:{success:v=>notices.push("success"),error:v=>notices.push("error")},
  };
  for(const name of ["LoadingPapers","Papers","PapersScope","Meta","MetaScope","LoadingMeta","MetaError","Questions","LoadingQuestions","ShowQuestions","EditingKey","Answers","AnswerScope","SavingKey","SaveError","ConfirmDelete","Deleting","PaperCode"]){
    c["set"+name]=v=>{effects.push(name);state[name]=typeof v==="function"?v(state[name]):v;};
  }
  const actions=vm.runInNewContext(stripTypeScriptTypes(page.slice(helperStart,helperEnd)+page.slice(start,end)+"\n({"+manageActions.join(",")+",updateAnswer})"),c);
  return {actions,state,effects,notices,subjectScope:scope,subjectScopeRef:scopeRef,paperScope,paperScopeRef,mountedRef,context:c};
}
function manageInvoke(h,name){return name==="fetchMeta"?h.actions[name]("same-security-id"):h.actions[name]();}
function manageResponse(name){
  const data=name==="fetchPapers"?[{paper_code:"same-security-id"}]:name==="fetchMeta"?{question_count:2,answer_count:2}:name==="handleViewQuestions"?[{question_text:"synthetic test"}]:name==="handleEditAnswers"?{answers:["A","B"]}:{};
  return {ok:true,json:async()=>data};
}
const originalManage=readFileSync(resolve(process.argv[2],managePath),"utf8");
const manageOriginal={...original,[managePath]:originalManage};
for(const name of manageActions){
  const calls=[];
  const p=await load(future,origin,async(target,o)=>{calls.push([target,new Headers(o.headers).get("Authorization")]);return manageResponse(name);});
  const session=await usersAdmin(p),h=manageHarness(manageOriginal,p,session);
  await usersRevoke(p,"admin",session);
  await manageInvoke(h,name);await tick();
  assert.ok(calls.length>=1);assert.equal(calls[0][1],"Bearer replacement-synthetic-token");baseline++;
}
for(const name of ["fetchPapers","fetchMeta","handleViewQuestions","handleEditAnswers"]){
  const d=deferred();let calls=0;
  const p=await load(future,origin,async()=>{calls++;return d.promise;});
  const session=await usersAdmin(p),h=manageHarness(manageOriginal,p,session);
  const pending=manageInvoke(h,name);await tick();assert.equal(calls,1);
  h.subjectScopeRef.current={subject:"verbal-reasoning"};h.paperScopeRef.current={subjectScope:h.subjectScopeRef.current,paperCode:"same-security-id"};
  const count=h.effects.length;
  d.resolve(manageResponse(name));await pending;
  assert.ok(h.effects.length>count);baseline++;
}
{
  const d=deferred(),calls=[];
  const p=await load(future,origin,async(target,o)=>{calls.push([target,new Headers(o.headers).get("Authorization")]);return calls.length===1?d.promise:manageResponse("fetchMeta");});
  const session=await usersAdmin(p),h=manageHarness(manageOriginal,p,session);
  const pending=h.actions.saveAnswers();await tick();await usersRevoke(p,"admin",session);d.resolve(manageResponse("saveAnswers"));await pending;await tick();
  assert.equal(calls.length,3);assert.ok(calls.slice(1).every(x=>x[1]==="Bearer replacement-synthetic-token"));baseline++;
}
{
  const p=await load(future,origin,async()=>({ok:false,status:403,json:async()=>({detail:"forbidden"})}));
  const session=await usersAdmin(p),h=manageHarness(manageOriginal,p,session);
  await h.actions.handleEditAnswers();
  assert.equal(h.state.EditingKey,true);assert.equal(h.state.Answers.length,2);assert.ok(h.state.Answers.every(a=>a===""));baseline++;
}
const manage=patched[managePath];
assert.match(patched["src/pages/Admin.tsx"],/<ManagePrintablePapersTab key=\{verified.revision\} session=\{verified\}/);repair++;
assert.match(manage,/subjectScopeRef.current = subjectScope;/);repair++;
assert.match(manage,/paperScopeRef.current = paperScope;/);repair++;
assert.match(manage,/papersScope === subjectScope \? paperList : \[\]/);repair++;
assert.match(manage,/metaScope === paperScope \? paperMeta : null/);repair++;
assert.match(manage,/editingKey && answerScope === paperScope/);repair++;
assert.doesNotMatch(manage,/\/admin\/(?:math|verbal-reasoning)\/printable\/delete/);repair++;
assert.match(manage,/Delete unavailable in UAT/);repair++;

for(const subject of ["maths","verbal-reasoning"]){
  for(const name of manageActions){
    for(const mode of ["admin","student","teacher","logout","quarantine","same-token-ABA","unmount","subject","subject-ABA",...(name==="fetchPapers"?[]:["paper","paper-ABA"])]){
      const p=await load(future,origin,()=>assert.fail("revoked/stale printable admin work must not send"));
      const session=await usersAdmin(p),h=manageHarness(patched,p,session,subject);
      if(mode==="unmount")h.mountedRef.current=false;
      else if(mode.startsWith("subject")){h.subjectScopeRef.current={subject:mode==="subject"?(subject==="maths"?"verbal-reasoning":"maths"):subject};h.paperScopeRef.current={subjectScope:h.subjectScopeRef.current,paperCode:"same-security-id"};}
      else if(mode.startsWith("paper"))h.paperScopeRef.current={subjectScope:h.subjectScope,paperCode:mode==="paper"?"different-security-id":"same-security-id"};
      else await usersRevoke(p,mode,session);
      await manageInvoke(h,name);
      assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);repair++;
    }
    if(name==="deletePaper"){
      const p=await load(future,origin,()=>assert.fail("unverified destructive endpoint"));
      const session=await usersAdmin(p),h=manageHarness(patched,p,session,subject);
      await h.actions.deletePaper();
      assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,["error"]);repair++;
      continue;
    }
    // Preserve all permitted exact request methods, subjects, paper codes,
    // answer normalization and save refresh contracts under the current identity.
    {
      const results=[];
      for(const src of [manageOriginal,patched]){
        const calls=[];
        const p=await load(future,origin,async(target,o)=>{
          calls.push([target,o.method??"GET",o.body??null,new Headers(o.headers).get("Authorization")]);
          return manageResponse(calls.length===1?name:target.includes("/questions/meta?")?"fetchMeta":"fetchPapers");
        });
        const session=await usersAdmin(p),h=manageHarness(src,p,session,subject);
        await manageInvoke(h,name);await tick();await tick();
        assert.equal(calls.length,name==="saveAnswers"?3:1);
        assert.deepEqual(h.notices,name==="saveAnswers"?["success"]:[]);
        results.push(calls);
      }
      assert.deepEqual(results[0],results[1]);repair++;
    }
    for(const transition of ["admin","same-token-ABA","unmount","subject","subject-ABA",...(name==="fetchPapers"?[]:["paper","paper-ABA"])]){
      for(const phase of ["transport-success","transport-error",...(name==="saveAnswers"?["error-body"]:name==="handleEditAnswers"||name==="fetchPapers"?["body"]:["body","error-body"])]){
        const d=deferred();let calls=0,bodies=0;
        const p=await load(future,origin,async(target,o)=>{
          calls++;assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
          assert.equal(calls,1,"stale follow-up forbidden");
          return phase.endsWith("body")?{ok:phase==="body",status:phase==="body"?200:403,json:()=>{bodies++;return d.promise;}}:d.promise;
        });
        const session=await usersAdmin(p),h=manageHarness(patched,p,session,subject);
        const pending=manageInvoke(h,name);await tick();
        assert.equal(calls,1);if(phase.endsWith("body"))assert.equal(bodies,1);
        const count=h.effects.length;
        if(transition==="unmount")h.mountedRef.current=false;
        else if(transition.startsWith("subject")){h.subjectScopeRef.current={subject:transition==="subject"?(subject==="maths"?"verbal-reasoning":"maths"):subject};h.paperScopeRef.current={subjectScope:h.subjectScopeRef.current,paperCode:"same-security-id"};}
        else if(transition.startsWith("paper"))h.paperScopeRef.current={subjectScope:h.subjectScope,paperCode:transition==="paper"?"different-security-id":"same-security-id"};
        else await usersRevoke(p,transition,session);
        h.state.Meta={questions:6,answers:5};h.state.Answers=["distinct-answer"];h.state.PaperCode="new-selection";
        if(phase==="transport-error")d.reject(Error("synthetic transport error"));
        else if(phase==="transport-success")d.resolve(manageResponse(name));
        else d.resolve(phase==="body"?await manageResponse(name).json():{detail:"synthetic error"});
        await pending;await tick();
        assert.equal(calls,1);assert.equal(h.effects.length,count);assert.deepEqual(h.notices,[]);
        assert.deepEqual(h.state.Answers,["distinct-answer"]);assert.equal(h.state.PaperCode,"new-selection");assert.equal(h.state.Meta.questions,6);repair++;
      }
    }
  }
  for(const options of [{noPapers:true},{noMeta:true},{noAnswers:true}]){
    const p=await load(future,origin,()=>assert.fail("unverified draft cannot be saved"));
    const session=await usersAdmin(p),h=manageHarness(patched,p,session,subject,options);
    await h.actions.saveAnswers();h.actions.updateAnswer(0,"not allowed");
    assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);repair++;
  }
  {
    const p=await load(future,origin,()=>assert.fail("wrong paper code"));
    const session=await usersAdmin(p),h=manageHarness(patched,p,session,subject);
    await h.actions.fetchMeta("other-security-id");
    assert.deepEqual(h.effects,[]);repair++;
  }
  for(const outcome of ["403","transport","malformed","too-long","empty","partial","objects"]){
    const p=await load(future,origin,async()=>{
      if(outcome==="transport")throw Error("synthetic outage");
      if(outcome==="403")return {ok:false,status:403,json:async()=>({detail:"forbidden"})};
      return {ok:true,json:async()=>outcome==="malformed"?{}:{answers:outcome==="too-long"?["A","B","C"]:outcome==="empty"?[]:outcome==="partial"?["A"]:[{correct_answer:"A"},{correct_answer:"B"}]}};
    });
    const session=await usersAdmin(p),h=manageHarness(patched,p,session,subject);
    await h.actions.handleEditAnswers();
    const allowed=["empty","partial","objects"].includes(outcome);
    assert.equal(h.state.EditingKey,allowed);assert.equal(h.state.AnswerScope===h.paperScope,allowed);
    assert.equal(h.state.Answers.length,allowed?2:0);assert.deepEqual(h.notices,allowed?[]:["error"]);
    repair++;
  }
}
const progressPath="src/pages/Admin.tsx";
const progressTabs=[["UserActivityTab","load","Users"],["MasteryTab","fetchData","Rows"]];
function progressHarness(src,p,session,tab,options={}){
  const [component,action,data]=tab, page=src[progressPath];
  const componentStart=page.indexOf("const "+component+" = ");
  const handlerStart=page.indexOf("  const "+action+" = useCallback",componentStart);
  const end=page.indexOf("  useEffect(",handlerStart);
  assert.ok(componentStart>=0&&handlerStart>componentStart&&end>handlerStart);
  const effects=[],notices=[],cleanups=[],state={[data]:options.initial??[]};
  const guardStart=page.indexOf("function useVerifiedAdminProgressRead(");
  let code=page.slice(handlerStart,end);
  if(guardStart>=0){
    const guardEnd=page.indexOf("const UserActivityTab = ",guardStart);
    assert.ok(guardEnd>guardStart);
    code=page.slice(guardStart,guardEnd)+"\nconst beginRead=useVerifiedAdminProgressRead(session);\n"+code;
  }
  const c={session,bindVerifiedAdminSession:p.b.bindVerifiedAdminSession,useMemo:fn=>fn(),useRef:x=>({current:x}),useLayoutEffect:fn=>cleanups.push(fn()),useCallback:fn=>fn,
    API_BASE:p.api.API_BASE,apiFetch:p.api.apiFetch,toast:{error:()=>notices.push("error")},
  };
  for(const name of ["Users","Rows","Loading","Error"]){
    c["set"+name]=v=>{effects.push(name);state[name]=typeof v==="function"?v(state[name]):v;};
  }
  const handler=vm.runInNewContext(stripTypeScriptTypes(code+"\n"+action),c);
  return {handler,effects,notices,state,data,unmount:()=>{for(const cleanup of cleanups)cleanup?.();}};
}
function progressData(tab,id){
  return tab[2]==="Users"?[{user_id:id,name:"Synthetic security test",email:"test@example.invalid",last_login:null,registered_at:null,usage:{math_sprint:0,word_sprint:0,nvr_sprint:0,vr_papers:0,english_papers:0,math_papers:0,spelling_sprint:0}}]:
    [{user_id:id,name:"Synthetic security test",email:"test@example.invalid",module:"spelling",lesson:"security-test-only",attempts:1,accuracy:0,mastery_level:"beginner",serving_difficulty:"easy"}];
}
function progressResponse(tab,id){return {ok:true,json:async()=>progressData(tab,id)};}
for(const tab of progressTabs){
  {
    const calls=[];
    const p=await load(future,origin,async(target,o)=>{calls.push([target,new Headers(o.headers).get("Authorization")]);return progressResponse(tab,1);});
    const session=await usersAdmin(p),h=progressHarness(original,p,session,tab);
    await usersRevoke(p,"admin",session);await h.handler();
    assert.equal(calls.length,1);assert.equal(calls[0][1],"Bearer replacement-synthetic-token");baseline++;
  }
  {
    const d=deferred();let bodies=0;
    const p=await load(future,origin,async()=>({ok:true,json:()=>{bodies++;return d.promise;}}));
    const session=await usersAdmin(p),h=progressHarness(original,p,session,tab);
    const pending=h.handler();await tick();assert.equal(bodies,1);
    await usersRevoke(p,"admin",session);
    const count=h.effects.length;d.resolve(progressData(tab,1));await pending;
    assert.ok(h.effects.length>count);assert.equal(h.state[h.data][0].user_id,1);baseline++;
  }
  {
    const d=deferred();let calls=0;
    const p=await load(future,origin,async()=>++calls===1?d.promise:progressResponse(tab,2));
    const session=await usersAdmin(p),h=progressHarness(original,p,session,tab);
    const pending=h.handler();await h.handler();assert.equal(h.state[h.data][0].user_id,2);
    d.resolve(progressResponse(tab,1));await pending;
    assert.equal(h.state[h.data][0].user_id,1);baseline++;
  }
  {
    const p=await load(future,origin,async()=>({ok:true,json:async()=>tab[2]==="Users"?{bad:"not an array"}:{rows:{bad:"not an array"}}}));
    const session=await usersAdmin(p),h=progressHarness(original,p,session,tab);
    await h.handler();assert.equal(Array.isArray(h.state[h.data]),false);baseline++;
  }
}
{
  const tab=progressTabs[0];
  const p=await load(future,origin,async()=>{throw Error("synthetic transport outage");});
  const session=await usersAdmin(p),h=progressHarness(original,p,session,tab,{initial:progressData(tab,1)});
  await h.handler();assert.equal(h.state.Users.length,1);assert.deepEqual(h.notices,["error"]);baseline++;
}
const progressPage=patched[progressPath];
for(const [component] of progressTabs){
  assert.ok(progressPage.includes("<"+component+" key={verified.revision} session={verified} />"));repair++;
}
assert.match(progressPage,/Activity unavailable/);repair++;
assert.match(progressPage,/requestRef.current === request/);repair++;
assert.match(progressPage,/viewRef.current === view/);repair++;
for(const tab of progressTabs){
  for(const mode of ["admin","student","teacher","logout","quarantine","same-token-ABA","unmount"]){
    const p=await load(future,origin,()=>assert.fail("revoked progress read must not send"));
    const session=await usersAdmin(p),h=progressHarness(patched,p,session,tab);
    if(mode==="unmount")h.unmount();else await usersRevoke(p,mode,session);
    await h.handler();assert.deepEqual(h.effects,[]);assert.deepEqual(h.notices,[]);repair++;
  }
  {
    const calls=[];
    for(const src of [original,patched]){
      const one=[];
      const p=await load(future,origin,async(target,o)=>{one.push([target,o.method??"GET",new Headers(o.headers).get("Authorization")]);return progressResponse(tab,1);});
      const session=await usersAdmin(p),h=progressHarness(src,p,session,tab);
      await h.handler();
      assert.equal(h.state[h.data][0].user_id,1);assert.equal(h.state.Loading,false);assert.deepEqual(h.notices,[]);calls.push(one);
    }
    assert.deepEqual(calls[0],calls[1]);repair++;
  }
  for(const transition of ["admin","student","teacher","logout","quarantine","same-token-ABA","unmount"]){
    for(const phase of ["headers","body","transport-error","body-error","http-error"]){
      const d=deferred();let calls=0,bodies=0;
      const p=await load(future,origin,async(target,o)=>{
        calls++;assert.equal(new Headers(o.headers).get("Authorization"),"Bearer old-synthetic-token");
        return phase.startsWith("body")?{ok:true,json:()=>{bodies++;return d.promise;}}:d.promise;
      });
      const session=await usersAdmin(p),h=progressHarness(patched,p,session,tab);
      const pending=h.handler();await tick();assert.equal(calls,1);
      if(phase.startsWith("body"))assert.equal(bodies,1);
      const count=h.effects.length;
      if(transition==="unmount")h.unmount();else await usersRevoke(p,transition,session);
      if(phase.endsWith("error")&&phase!=="http-error")d.reject(Error("synthetic transport outage"));
      else if(phase==="http-error")d.resolve({ok:false,status:403,json:async()=>({detail:"forbidden"})});
      else if(phase==="body")d.resolve(progressData(tab,1));else d.resolve(progressResponse(tab,1));
      await pending;
      assert.equal(h.effects.length,count);assert.deepEqual(h.notices,[]);assert.equal(h.state[h.data].length,0);assert.equal(calls,1);repair++;
    }
  }
  // Old refresh completion cannot overwrite a newer success/failure, clear
  // loading while the latest request is pending, or report a stale error.
  for(const phase of ["old-success","old-body","old-error","old-http-error"]){
    for(const newest of ["success","failure","pending"]){
      const d=deferred(),latest=deferred();let calls=0;
      const p=await load(future,origin,async()=>{
        calls++;
        if(calls===1)return phase==="old-body"?{ok:true,json:()=>d.promise}:d.promise;
        return newest==="success"?progressResponse(tab,2):newest==="failure"?{ok:false,status:403}:latest.promise;
      });
      const session=await usersAdmin(p),h=progressHarness(patched,p,session,tab);
      const old=h.handler();await tick();
      const next=h.handler();await tick();if(newest!=="pending")await next;
      const count=h.effects.length,notices=h.notices.length;
      if(phase==="old-error")d.reject(Error("synthetic outage"));
      else if(phase==="old-http-error")d.resolve({ok:false,status:403});
      else if(phase==="old-body")d.resolve(progressData(tab,1));else d.resolve(progressResponse(tab,1));
      await old;
      assert.equal(calls,2);assert.equal(h.effects.length,count);assert.equal(h.notices.length,notices);
      if(newest==="pending"){assert.equal(h.state.Loading,true);latest.resolve(progressResponse(tab,2));await next;}
      if(newest!=="failure"){assert.equal(h.state[h.data][0].user_id,2);assert.equal(h.state.Error,null);}
      else{assert.equal(h.state[h.data].length,0);assert.ok(h.state.Error);}
      assert.equal(h.state.Loading,false);repair++;
    }
  }
  for(const kind of ["403","transport","body","malformed","null","empty",...(tab[2]==="Rows"?["envelope"]:[])]){
    const p=await load(future,origin,async()=>{
      if(kind==="403")return {ok:false,status:403};
      if(kind==="transport")throw Error("synthetic outage");
      return {ok:true,json:async()=>{
        if(kind==="body")throw Error("synthetic JSON parse error");
        if(kind==="malformed")return tab[2]==="Rows"?{rows:{bad:1}}:{bad:1};
        if(kind==="null")return null;
        if(kind==="envelope")return {rows:progressData(tab,2)};
        return [];
      }};
    });
    const session=await usersAdmin(p),h=progressHarness(patched,p,session,tab,{initial:progressData(tab,1)});
    await h.handler();
    const allowed=["empty","envelope"].includes(kind);
    assert.equal(h.state.Loading,false);
    assert.equal(h.state[h.data].length,kind==="envelope"?1:0);
    if(kind==="envelope")assert.equal(h.state[h.data][0].user_id,2);
    assert.equal(h.state.Error===null,allowed);
    assert.deepEqual(h.notices,tab[2]==="Users"&&!allowed?["error"]:[]);
    repair++;
  }
}
// Purchases are expressly excluded from UAT. Reconstruct the prior reviewed
// transport by removing only this cycle's new guard, then verify its blob.
const purchasesPath="src/components/admin/PurchaseEventsTab.tsx";
const priorCommerceApi=patched["src/lib/api.ts"]
  .replace(/\/\/ Commerce reporting is outside the approved UAT scope, even for admins\.\nconst blockedUatCommercePaths = new Set\(\[\n  "\/admin\/purchases\/events",\n  "\/admin\/purchases\/events\/export\.csv",\n\]\);\n\n/, "")
  .replace('  if (blockedUatCommercePaths.has("/" + routeParts.join("/"))) {\n    throw new Error("Commerce reporting is disabled in isolated UAT");\n  }\n', "");
assert.equal(blob(priorCommerceApi),"ba458bcfb884495ef814ae38a134cfb76933bcd6");
const previousCommerce={...patched,"src/lib/api.ts":priorCommerceApi.replace("new Set<string>();",'new Set<string>(["https://isolated-uat.example.invalid"]);')};
function commerceHarness(p) {
  const page=original[purchasesPath],start=page.indexOf("  const fetchRows = async"),end=page.indexOf("  useEffect",start);
  assert.ok(start>0&&end>start);
  const effects=[],downloads=[],notices=[];
  const h=vm.runInNewContext(stripTypeScriptTypes(page.slice(start,end)+"\n({fetchRows,exportCsv})"),{
    API_BASE:origin,apiFetch:p.api.apiFetch,query:"student_email=synthetic%40example.invalid",
    setLoading:x=>effects.push(["loading",x]),setItems:x=>effects.push(["items",x]),setGaps:x=>effects.push(["gaps",x]),
    toast:{error:e=>notices.push(e)},
    URL:{createObjectURL:()=> "blob:synthetic",revokeObjectURL:()=>{}},
    document:{body:{appendChild:()=>{}},createElement:()=>({click:()=>downloads.push("download"),remove:()=>{}})}
  });
  return {h,effects,downloads,notices};
}
assert.match(original[purchasesPath],/useEffect\(\(\) => \{\s*fetchRows\(\)/);baseline++;
const commerceData=()=>({items:[{buyer_email:"synthetic@example.invalid"}],reporting_gaps:[]});
for(const action of ["fetchRows","exportCsv"]){
  const calls=[];
  const p=await load(previousCommerce,origin,async(target,o)=>{
    calls.push([target,new Headers(o.headers).get("Authorization")]);
    return {ok:true,json:async()=>commerceData(),blob:async()=>new Blob(["synthetic"])};
  });
  const session=await usersAdmin(p),h=commerceHarness(p);
  await usersRevoke(p,"admin",session);
  await h.h[action]();
  assert.equal(calls.length,1);assert.equal(calls[0][1],"Bearer replacement-synthetic-token");
  if(action==="exportCsv")assert.deepEqual(h.downloads,["download"]);
  else assert.ok(h.effects.some(x=>x[0]==="items"&&x[1].length===1));
  baseline++;
}
for(const action of ["fetchRows","exportCsv"]){
  const d=deferred();
  const p=await load(previousCommerce,origin,async()=>({ok:true,json:()=>d.promise,blob:()=>d.promise}));
  const session=await usersAdmin(p),h=commerceHarness(p),pending=h.h[action]();
  await tick();await usersRevoke(p,"student",session);
  d.resolve(action==="fetchRows"?commerceData():new Blob(["synthetic"]));
  await pending;
  if(action==="exportCsv")assert.deepEqual(h.downloads,["download"]);
  else assert.ok(h.effects.some(x=>x[0]==="items"&&x[1].length===1));
  baseline++;
}
// The actual pinned replacement is inert: no lifecycle reads, inputs, event
// handlers, commerce client or download capability. TSX rendering is not run.
const purchasePage=patched[purchasesPath];
assert.match(purchasePage,/Purchase-event reporting and export are unavailable in isolated UAT/);repair++;
assert.doesNotMatch(purchasePage,/apiFetch|fetch\(|useEffect|useState|useMemo|onClick|onChange|<Button|<Input|<Select|createObjectURL|document\.|\/admin\/purchases/);repair++;
assert.equal(purchasePage.match(/^import /gm).length,1);assert.match(purchasePage,/from "@\/components\/ui\/card"/);repair++;
assert.match(patched["src/pages/Admin.tsx"],/<TabsContent value="purchases"><PurchaseEventsTab \/><\/TabsContent>/);repair++;
// Even an accidentally retained legacy caller cannot reach the two excluded
// endpoints with a current or replacement identity in the shared transport.
for(const mode of ["admin-current","admin","student","teacher","logout","quarantine","same-token-ABA"]){
  const p=await load(future,origin,()=>assert.fail("purchase reporting must not reach network"));
  const session=await usersAdmin(p),h=commerceHarness(p);
  if(mode!=="admin-current")await usersRevoke(p,mode,session);
  await h.h.fetchRows();await h.h.exportCsv();
  assert.deepEqual(h.downloads,[]);
  assert.equal(h.effects.some(x=>x[0]==="items"||x[0]==="gaps"),false);
  assert.equal(h.notices.length,2);
  assert.ok(h.notices.every(x=>x==="Commerce reporting is disabled in isolated UAT"));repair++;
}
console.log("PASS: "+baseline+" baseline defect reproductions and "+repair+" repair cases (no network, no browser/real identity)");
