/** Koffi binding to the one native Atelier client. No wire protocol or receipt state. */
import koffi from "koffi";
import { AsyncLocalStorage } from "node:async_hooks";

export class DomainExecutionFailed extends Error {
  constructor(payload) { super(JSON.stringify(payload)); this.payload = payload; }
}
class DomainRequestError extends Error {
  constructor(error) { super(`${error.status}: ${JSON.stringify(error.data)}`); Object.assign(this, error); }
}

const lib = koffi.load(process.env.ATELIER_CLIENT);
if (lib.func("uint32_t atelier_version()")() >>> 16 !== 2) throw Error("Atelier ABI 2 is required");
const callback = koffi.pointer(koffi.proto("void *Action(uint64_t,const char *)"));
const free = lib.func("void atelier_free(void *)");
const api = Object.fromEntries(Object.entries({open:"s",close:"u",handler:"usc",on:"usc",run:"uscc",
  bindings:"u",defer:"",finish:"up",ok:"s",fail:"s",log:"usss",begin:"ussscc",runtime:"uss",observer:"uss"})
  .map(([name,args]) => [name, lib.func("atelier_"+name,"void *",Array.from(args,x=>({s:"const char *",u:"uint64_t",p:"void *",c:callback})[x]))]));
function unwrap(result) { if (result.error) throw new DomainRequestError(result.error); return result.ok; }
function take(p) {
  if (!p) throw Error("Native ABI returned no result");
  try { return unwrap(JSON.parse(koffi.decode(p,"char",-1))); } finally { free(p); }
}
function invoke(fn,...args) {
  return new Promise((resolve,reject) => fn.async(...args,(err,p)=>{
    try { if(err) throw err; resolve(take(p)); } catch(e) { reject(e); }
  }));
}
function failure(error) {
  return api.fail(JSON.stringify(error instanceof DomainExecutionFailed ? error.payload :
    {error:"handler_exception",reason:String(error)}));
}

export class AtelierDomain {
  constructor(domain) {
    this.domain = domain;
    this.handle = take(api.open(JSON.stringify({abi:2,domain})));
    this.scope = new AsyncLocalStorage();
    this.pins = new Set();
    this.logger = Object.fromEntries(["debug","info","warn","error"].map(level=>[level,(message,fields={})=>
      take(api.log(this.current,level,String(message),JSON.stringify(fields)))]));
  }
  get current() { const live=this.scope.getStore(); return live?.active ? live.scope : this.handle; }
  pin(fn) { const ptr=koffi.register(fn,callback); this.pins.add(ptr); return ptr; }
  makeCallback(fn, handler=false) {
    if(!fn) return null;
    return this.pin((scope,json)=>{
      const live={scope,active:handler};
      this.scope.run(live,async()=>{
        let output;
        try { output=api.ok(JSON.stringify(await fn(JSON.parse(json)) ?? null)); }
        catch(e) { output=failure(e); }
        finally { live.active=false; }
        try { take(api.finish(scope,output)); } catch(e) { console.error("ABI completion failed",String(e)); }
      });
      return api.defer();
    });
  }
  handler(name,fn,contract) {
    take(api.handler(this.handle,JSON.stringify({...contract,name}),this.makeCallback(fn,true)));
  }
  onObservation(fn) { take(api.on(this.handle,"observation",this.makeCallback(fn))); }
  get bindings() { return take(api.bindings(this.handle)); }
  async runAsync({onStart,onClose}={}) {
    try { return await invoke(api.run,this.handle,null,this.makeCallback(onStart),this.makeCallback(onClose)); }
    finally {
      await invoke(api.close,this.handle);
      for(const ptr of this.pins) koffi.unregister(ptr);
      this.pins.clear();
    }
  }
  request(target,kind,params={},data={},options={}) {
    const body=JSON.stringify({params,data,timeout_ms:options.timeout});
    return new Promise((resolve,reject)=>{
      const done=this.pin((_,json)=>{
        try { resolve(unwrap(JSON.parse(json))); } catch(e) { reject(e); }
        setImmediate(()=>{if(this.pins.delete(done)) koffi.unregister(done);});
        return null;
      });
      try { take(api.begin(this.current,target,kind,body,null,done)); }
      catch(e){ if(this.pins.delete(done)) koffi.unregister(done); reject(e); }
    });
  }
  queryRuntime(params={}) { return invoke(api.runtime,this.current,"QueryRuntime",JSON.stringify({params})); }
  subscribeObserver(params={}) { return invoke(api.observer,this.current,"SubscribeObserver",JSON.stringify({params})); }
}
