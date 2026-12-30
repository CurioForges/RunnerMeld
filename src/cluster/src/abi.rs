//! Native C ABI binding for Cluster. The Rust client library owns the transport,
//! request receipts, registration, and lifecycle. This module only converts
//! JSON and ties foreign callbacks to the existing Tokio application runtime.
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashMap, ffi::{c_char,CStr,CString}, future::Future, pin::Pin,
    ptr, sync::{Arc, Mutex, OnceLock, atomic::{AtomicU64, Ordering}}, time::Duration};

#[derive(Clone, Debug, Deserialize)]
pub struct DomainRequestError { pub status:String, pub data:Value, pub message_id:Option<String> }
impl std::fmt::Display for DomainRequestError { fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {write!(f,"{}: {}",self.status,self.data)} }
impl std::error::Error for DomainRequestError {}
#[derive(Clone, Debug)]
pub struct DomainExecutionFailed(pub Value);
impl std::fmt::Display for DomainExecutionFailed {fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result {write!(f,"{}",self.0)}}
impl std::error::Error for DomainExecutionFailed {}
type Result<T> = std::result::Result<T,DomainRequestError>;
type Outcome = std::result::Result<Value,DomainExecutionFailed>;
#[derive(Deserialize)] pub struct Message {target:String,pub source_domain:String,pub data:Value}
#[derive(Deserialize)] pub struct Receipt {pub data:Value}
type P=*mut c_char;
type S=*const c_char;
type Callback=unsafe extern "C" fn(u64,S)->P;
type Facility=unsafe extern "C" fn(u64,S,S)->P;
struct Native {
    _lib: libloading::Library,
    free:unsafe extern "C" fn(P), open:unsafe extern "C" fn(S)->P,
    close:unsafe extern "C" fn(u64)->P, handler:unsafe extern "C" fn(u64,S,Callback)->P,
    on:unsafe extern "C" fn(u64,S,Callback)->P, run:unsafe extern "C" fn(u64,S,Option<Callback>,Option<Callback>)->P,
    ok:unsafe extern "C" fn(S)->P, fail:unsafe extern "C" fn(S)->P, defer:unsafe extern "C" fn()->P,
    finish:unsafe extern "C" fn(u64,P)->P, request:unsafe extern "C" fn(u64,S,S,S,Option<Callback>)->P,
    storage:Facility, observer:Facility, runtime:Facility, notify:Facility,
    log:unsafe extern "C" fn(u64,S,S,S)->P,
}
fn local(status:&str,data:Value)->DomainRequestError {DomainRequestError{status:status.into(),data,message_id:None}}
fn string(s:&str)->CString {CString::new(s).expect("ABI string contains NUL")}
fn encode(v:&Value)->CString {string(&v.to_string())}
impl Native {
    fn load()->Result<Self> {
        let path=std::env::var_os("ATELIER_CLIENT").ok_or_else(||local("abi_library_missing",json!({})))?;
        unsafe {
            let lib=libloading::Library::new(path).map_err(|e|local("abi_library_load",json!(e.to_string())))?;
            macro_rules! sym {($name:literal)=>{*lib.get(concat!("atelier_",$name,"\0").as_bytes()).map_err(|e|local("abi_symbol_missing",json!(e.to_string())))?}}
            let version:unsafe extern "C" fn()->u32=sym!("version");
            if version()>>16!=2 {return Err(local("abi_version_mismatch",json!(version())))}
            Ok(Self{free:sym!("free"),open:sym!("open"),close:sym!("close"),handler:sym!("handler"),on:sym!("on"),run:sym!("run"),ok:sym!("ok"),fail:sym!("fail"),defer:sym!("defer"),finish:sym!("finish"),request:sym!("request"),storage:sym!("storage"),observer:sym!("observer"),runtime:sym!("runtime"),notify:sym!("notify"),log:sym!("log"),_lib:lib})
        }
    }
    unsafe fn take(&self,p:P)->Result<Value> {
        if p.is_null(){return Err(local("abi_no_result",json!({})))}
        let result=serde_json::from_slice::<Value>(unsafe{CStr::from_ptr(p).to_bytes()});
        unsafe{(self.free)(p)};
        let v=result.map_err(|e|local("abi_invalid_json",json!(e.to_string())))?;
        if let Some(err)=v.get("error"){return Err(serde_json::from_value(err.clone()).unwrap_or_else(|_|local("abi_invalid_error",err.clone())))}
        v.get("ok").cloned().ok_or_else(||local("abi_invalid_result",v))
    }
    fn complete(&self,scope:u64,result:Outcome) {
        let p=unsafe {match result{Ok(v)=>(self.ok)(encode(&v).as_ptr()),Err(e)=>(self.fail)(encode(&e.0).as_ptr())}};
        if let Err(e)=unsafe{self.take((self.finish)(scope,p))}{eprintln!("ABI callback completion: {e}");}
    }
}
static NATIVE:OnceLock<Native>=OnceLock::new();
static ACTIVE:OnceLock<Arc<State>>=OnceLock::new();
fn native()->&'static Native {NATIVE.get().expect("ABI not initialized")}
tokio::task_local!{static SCOPE:u64;}
type Work=Pin<Box<dyn Future<Output=Outcome>+Send>>;
type Handler=Arc<dyn Fn(Message)->Work+Send+Sync>;
type Hook=Box<dyn FnOnce()->Pin<Box<dyn Future<Output=Result<()>>+Send>>+Send>;
struct State {
    name:String, handle:AtomicU64, handlers:Mutex<HashMap<String,(Value,Handler)>>,
    observations:Mutex<Vec<Arc<dyn Fn(Value)+Send+Sync>>>, runtime:OnceLock<tokio::runtime::Handle>,
    start:Mutex<Option<Hook>>, close:Mutex<Option<Hook>>,
}
#[derive(Clone)] pub struct AtelierDomain(Arc<State>);
unsafe fn payload(data:S)->std::result::Result<Value,serde_json::Error> {serde_json::from_slice(unsafe{CStr::from_ptr(data).to_bytes()})}
unsafe extern "C" fn call_handler(scope:u64,data:S)->P {
    let state=ACTIVE.get().unwrap();
    let msg=unsafe{payload(data)}.and_then(serde_json::from_value::<Message>);
    let result=msg.ok().and_then(|m|{
        let handler=state.handlers.lock().unwrap().get(&m.target).map(|(_,f)|f.clone());
        handler.map(|f|(f,m))
    });
    if let Some((f,msg))=result {
        let runtime=state.runtime.get().unwrap();
        runtime.spawn(async move {
            let result=tokio::spawn(SCOPE.scope(scope,async move {f(msg).await})).await;
            native().complete(scope,result.unwrap_or_else(|e|Err(DomainExecutionFailed(json!({"error":"handler_exception","reason":e.to_string()})))));
        });
        unsafe{(native().defer)()}
    }else{unsafe{(native().fail)(encode(&json!({"error":"unknown_handler"})).as_ptr())}}
}
unsafe extern "C" fn observed(_:u64,data:S)->P {
    if let Ok(v)=unsafe{payload(data)} {
        let callbacks=ACTIVE.get().unwrap().observations.lock().unwrap().clone();
        for f in callbacks {let x=v.clone();let _=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||f(x)));}
    }
    ptr::null_mut()
}
fn call_hook(scope:u64,is_start:bool)->P {
    let state=ACTIVE.get().unwrap();
    let hook=if is_start{state.start.lock().unwrap().take()}else{state.close.lock().unwrap().take()};
    state.runtime.get().unwrap().spawn(async move {
        let result=match hook {Some(f)=>f().await,None=>Ok(())};
        native().complete(scope,result.map(|_|Value::Null).map_err(|e|DomainExecutionFailed(json!({"error":"lifecycle_hook","reason":e.to_string()}))));
    });
    unsafe{(native().defer)()}
}
unsafe extern "C" fn start_hook(scope:u64,_:S)->P {call_hook(scope,true)}
unsafe extern "C" fn close_hook(scope:u64,_:S)->P {call_hook(scope,false)}
impl AtelierDomain {
    pub fn new(name:&str)->Self {Self(Arc::new(State{name:name.into(),handle:AtomicU64::new(0),handlers:Mutex::new(HashMap::new()),observations:Mutex::new(vec![]),runtime:OnceLock::new(),start:Mutex::new(None),close:Mutex::new(None)}))}
    fn scope(&self)->u64 {SCOPE.try_with(|s|*s).unwrap_or_else(|_|self.0.handle.load(Ordering::Acquire))}
    pub fn handler<F,Fut>(&self,name:&str,contract:Value,f:F) where F:Fn(Message)->Fut+Send+Sync+'static,Fut:Future<Output=Outcome>+Send+'static {
        let mut contract=contract;contract["name"]=json!(name);
        self.0.handlers.lock().unwrap().insert(format!("{}.{}",self.0.name,name),(contract,Arc::new(move |m|Box::pin(f(m)))));
    }
    pub fn on_observation(&self,f:impl Fn(Value)+Send+Sync+'static){self.0.observations.lock().unwrap().push(Arc::new(f));}
    pub async fn run_with<F,Fut,C,Cut>(&self,start:F,close:C)->Result<()> where F:FnOnce()->Fut+Send+'static,Fut:Future<Output=Result<()>>+Send+'static,C:FnOnce()->Cut+Send+'static,Cut:Future<Output=Result<()>>+Send+'static {
        NATIVE.set(Native::load()?).map_err(|_|local("abi_already_initialized",json!({})))?;
        ACTIVE.set(self.0.clone()).map_err(|_|local("domain_already_initialized",json!({})))?;
        self.0.runtime.set(tokio::runtime::Handle::current()).map_err(|_|local("runtime_already_initialized",json!({})))?;
        *self.0.start.lock().unwrap()=Some(Box::new(move ||Box::pin(start())));
        *self.0.close.lock().unwrap()=Some(Box::new(move ||Box::pin(close())));
        let n=native();let handle=unsafe{n.take((n.open)(encode(&json!({"abi":2,"domain":self.0.name})).as_ptr()))?}.as_u64().ok_or_else(||local("abi_invalid_handle",json!({})))?;
        self.0.handle.store(handle,Ordering::Release);
        let result=async {
            for (definition,_) in self.0.handlers.lock().unwrap().values(){unsafe{n.take((n.handler)(handle,encode(definition).as_ptr(),call_handler))?};}
            unsafe{n.take((n.on)(handle,string("observation").as_ptr(),observed))?};
            tokio::task::spawn_blocking(move ||unsafe{n.take((n.run)(handle,ptr::null(),Some(start_hook),Some(close_hook)))}).await.map_err(|e|local("abi_join",json!(e.to_string())))??;
            Ok(())
        }.await;
        let closed=tokio::task::spawn_blocking(move ||unsafe{n.take((n.close)(handle))}).await.map_err(|e|local("abi_join",json!(e.to_string())))?;
        result.and(closed.map(|_|()))
    }
    async fn facility(&self,f:Facility,op:&str,params:Value,data:Value)->Result<Value> {
        let scope=self.scope();let op=string(op);let body=encode(&json!({"params":params,"data":data}));
        tokio::task::spawn_blocking(move ||unsafe{native().take(f(scope,op.as_ptr(),body.as_ptr()))}).await.map_err(|e|local("abi_join",json!(e.to_string())))?
    }
    pub async fn request(&self,target:&str,op:&str,params:Value,data:Value,timeout:Option<Duration>)->Result<Receipt>{
        let scope=self.scope();let target=string(target);let op=string(op);let mut body=json!({"params":params,"data":data});if let Some(t)=timeout{body["timeout_ms"]=json!(t.as_millis() as u64)}let body=encode(&body);
        let v=tokio::task::spawn_blocking(move ||unsafe{native().take((native().request)(scope,target.as_ptr(),op.as_ptr(),body.as_ptr(),None))}).await.map_err(|e|local("abi_join",json!(e.to_string())))??;
        serde_json::from_value(v).map_err(|e|local("abi_invalid_receipt",json!(e.to_string())))
    }
    pub async fn storage_query(&self,params:Value)->Result<Value>{self.facility(native().storage,"StorageQuery",params,json!({})).await}
    pub async fn storage_insert(&self,record_id:&str,category:&str,data:Value,upsert:bool)->Result<Value>{self.facility(native().storage,"StorageInsert",json!({"record_id":record_id,"category":category,"upsert":upsert}),data).await}
    pub async fn storage_update(&self,record_id:&str,data:Value,patch:bool)->Result<Value>{self.facility(native().storage,"StorageUpdate",json!({"record_id":record_id,"patch":patch}),data).await}
    pub async fn query_runtime(&self,params:Value)->Result<Value>{self.facility(native().runtime,"QueryRuntime",params,json!({})).await}
    pub async fn subscribe_observer(&self)->Result<Value>{self.facility(native().observer,"SubscribeObserver",json!({}),json!({})).await}
    pub async fn notify(&self,level:&str,message:&str,title:&str,details:Value)->Result<Value>{self.facility(native().notify,title,json!({"level":level,"severity":level}),json!({"title":title,"message":message,"details":details})).await}
    pub async fn log(&self,level:&str,message:&str,fields:Value)->Result<Value>{let scope=self.scope();let(level,message,fields)=(string(level),string(message),encode(&fields));tokio::task::spawn_blocking(move ||unsafe{native().take((native().log)(scope,level.as_ptr(),message.as_ptr(),fields.as_ptr()))}).await.map_err(|e|local("abi_join",json!(e.to_string())))?}
}
