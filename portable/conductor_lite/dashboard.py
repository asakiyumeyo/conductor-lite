"""All assets are local to the zipapp. The dashboard cannot control jobs."""

HTML = r"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Conductor Lite · 作业监测</title>
<style>
*{box-sizing:border-box}body{margin:0;color:#192b43;background:#f4f6f9;font:15px/1.55 system-ui,sans-serif;font-variant-numeric:tabular-nums}
header{background:#102638;color:white}nav,main{max-width:1200px;margin:auto;padding:0 32px}
nav,article,.line,.title,.legend{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
nav{height:72px}b{font-weight:650}nav b{font-size:21px;letter-spacing:-.65px}
nav svg{color:#5ae7c1}nav span{font-size:12px;color:#9de9d8;border:1px solid #416461;border-radius:5px;padding:1px 7px}
button,input{font:inherit;border-radius:8px;padding:10px 15px}
button{border:1px solid #d5dde6;color:inherit;background:#fff;cursor:pointer}
button:hover{border-color:#229c88}button:focus-visible,input:focus-visible{outline:3px solid #52bfdf}
#logout{margin-left:auto;color:#bed0dc;background:none;border:none;font-size:14px}
main{padding-top:34px;padding-bottom:44px}
#login{max-width:450px;margin:10vh auto 0;background:#fff;padding:36px;border:1px solid #dfe5ed;border-radius:16px}
#login input,#login button{display:block;width:100%;margin-top:12px;border:1px solid #c9d5de}
#login button{background:#087964;border:0;color:white;font-weight:600}
small,p,.legend,time{color:#61728a}small{font-size:13px}h1,h2,p{margin:0}h1{font-size:28px}h2{font-size:18px}p{margin:8px 0 16px}
.title,.line{justify-content:space-between}.title{margin-bottom:22px}
#metrics,#sites{display:grid;grid-template-columns:repeat(4,1fr);gap:16px;margin-bottom:32px}
article{display:block;border-top:3px solid var(--tag);padding:15px 20px;background:#fff;border-radius:4px 4px 12px 12px}
strong{font-size:32px;display:block;letter-spacing:-1px}
#sites{grid-template-columns:repeat(auto-fit,minmax(min(316px,100%),1fr));margin-top:14px}
.site{text-align:left;padding:20px;min-width:0;border-radius:12px}
.site[aria-pressed=true]{border-color:#0a8774;box-shadow:0 0 0 1px #0a8774}
.site b,.site small,td{overflow-wrap:anywhere}.site b{font-size:18px}
.tag{display:inline-block;border-radius:5px;background:#e6f6ef;color:#0d725c;padding:3px 9px;font-size:13px}
.warn{color:#a55211;background:#fff1d9}.muted{color:#5e6d7f;background:#e9edf3}
.bad{color:#ac3434;background:#ffebeb}.site .line{margin-bottom:8px}
.bar{height:8px;display:flex;background:#edf1f6;border-radius:4px;overflow:hidden;margin:16px 0 8px}
i{display:inline-block;background:var(--tag);width:9px;height:9px;border-radius:2px;margin-right:5px}
.legend{font-size:13px;gap:14px}.legend span{white-space:nowrap}
#detail{background:white;border:1px solid #dce3ea;border-radius:12px;padding:20px}
#detail h2{overflow-wrap:anywhere}table{width:100%;border-collapse:collapse;margin-top:12px;table-layout:fixed}th,td{text-align:left;font-size:14px;border-top:1px solid #edf0f5;padding:10px 5px}th{font-weight:500;color:#61728a}td:first-child,td:last-child{font:14px ui-monospace,monospace}th:first-child{width:48%}
#notice{color:#a34914;margin:12px auto;max-width:780px}#pulse:before{content:'';display:inline-block;width:8px;height:8px;background:#0f997b;border-radius:50%;margin-right:7px}
[hidden]{display:none!important}
@media(max-width:680px){nav,main{padding-left:16px;padding-right:16px}nav{height:60px}main{padding-top:22px}#metrics{grid-template-columns:1fr 1fr;gap:10px}article{padding:12px 14px}strong{font-size:26px}h1{font-size:24px}#login{padding:22px}#detail{padding:14px}th:first-child{width:39%}#pulse{font-size:12px}}
</style></head>
<body><header><nav>
<svg width="29" height="30" viewBox="0 0 32 32" fill="none" stroke="currentColor" stroke-linecap="round" stroke-width="4"><path d="M4 9h15m8 0h1M4 16h4m8 0h12M4 23h10m8 0h6"/></svg><b>Conductor</b><span>LITE</span>
<button hidden id="logout">断开</button></nav></header>
<main>
<div role="alert" id="notice"></div>
<form id="login"><h1>连接作业监测中心</h1>
<p>在监测中心的工作目录运行 <code>key</code> 子命令，输入本次连接使用的密钥。</p>
<label>监测密钥<input type="password" autocomplete="off" required id="secret"></label>
<button type="submit">查看站点</button><p><small>只读监测 · 刷新页面后需要重新输入</small></p></form>
<section hidden id="board">
<div class="title"><h1>作业总览</h1><small id="pulse"></small></div>
<div id="metrics"></div>
<div class="line"><h2>计算站点</h2><small>汇总只计在线站点 · 选择站点查看最近作业</small></div>
<div id="sites"></div><section id="detail" hidden></section>
</section></main>
<script>
const $=id=>document.getElementById(id);
let key='',selected='',timer,epoch=0,latest;
const node=(tag,value='',cls='')=>{let n=document.createElement(tag);n.textContent=value;n.className=cls;return n};
const line=(...items)=>{let n=node('div','','line');n.append(...items);return n};
const labels={queued:'待提交',pending:'排队中',submitting:'提交中',running:'运行中',succeeded:'已成功',failed:'失败',unknown:'待核实'};
const reasons={paused:'已暂停',disk:'磁盘余量不足',resource:'等待资源',probe:'采样异常',unknown:'等待核实',full:'容量已满',offline:'已离线',none:'在线'};
const colors=['#148672','#3b72cd','#7a64bc','#bd681b'];
function render(data){
  latest=data;
  const sites=data.sites,online=sites.filter(s=>!s.stale);
  const total=(...ks)=>online.reduce((a,s)=>a+ks.reduce((b,k)=>b+s.counts[k],0),0);
  $('pulse').textContent='每 5 秒更新 · '+new Date(data.now*1000).toLocaleTimeString();
  $('metrics').replaceChildren();
  [['在线站点',online.length+' / '+sites.length],['运行中',total('running')],['待提交与排队',total('queued','submitting','pending')],['失败与待核实',total('failed','unknown')]].forEach(([t,v],i)=>{
    let n=node('article');n.style.setProperty('--tag',colors[i]);n.append(node('small',t),node('strong',v));$('metrics').append(n)
  });
  let active=sites.find(s=>s.site===selected)||sites[0];selected=active?.site||'';
  let focus=document.activeElement?.dataset?.site;
  $('sites').replaceChildren();$('detail').hidden=!active;
  if(!active){$('sites').append(node('p','还没有站点上报。请检查站点的监测地址和密钥，然后启动 run。'));return}
  for(const s of sites){
    let card=node('button','','site'),c=s.counts;
    let flag=s.stale?'offline':s.paused?'paused':s.hold;
    let label=node('span',reasons[flag],'tag '+(flag==='offline'?'muted':['none','full'].includes(flag)?'':'warn'));
    card.dataset.site=s.site;card.setAttribute('aria-pressed',String(s.site===selected));
    card.append(line(node('b',s.site),label));
    let age=Math.max(0,Math.floor(data.now-s.received));
    card.append(line(node('small',(s.backend==='slurm'?'Slurm':'本地')+' · 上限 '+s.slots),node('small',(age<60?age+' 秒':Math.floor(age/60)+' 分钟')+'前上报')));
    let bars=node('div','','bar'),legend=node('div','','legend');
    [c.running,c.pending+c.submitting,c.queued,c.unknown].forEach((v,i)=>{
      let k=node('span'),dot=node('i');dot.style.background=colors[i];k.append(dot,['运行 ','提交与排队 ','待发 ','待核实 '][i]+v);legend.append(k);
      if(i!==2){let part=node('span');part.style.width=(100*v/Math.max(s.slots,c.running+c.pending+c.submitting+c.unknown))+'%';part.style.background=colors[i];bars.append(part)}
    });
    card.append(bars,legend,node('p','成功 '+c.succeeded+'　失败 '+c.failed),node('small','工作盘剩余 '+(s.free_mb/1024).toFixed(1)+' GiB'+(s.stale?' · 上次快照':' ')));
    if(s.host)card.append(node('div','CPU '+s.host.cpu+'%　内存 '+s.host.ram+'%'));
    card.onclick=()=>{selected=s.site;render(latest)};
    $('sites').append(card);if(focus===s.site)card.focus({preventScroll:true})
  }
  let box=$('detail'),tab=node('table'),tr=node('tr');
  box.replaceChildren(line(node('h2',active.site+' 的最近作业'),node('small',active.stale?'离线 · 状态可能已过期':'最近更新的 12 条以内')));
  for(let title of ['任务 ID','状态',active.backend==='slurm'?'Slurm 作业号':'监护进程 PID']) tr.append(node('th',title));tab.append(tr);
  for(let j of active.recent){let r=node('tr'),d=node('td');d.append(node('span',labels[j.state],'tag '+({failed:'bad',unknown:'warn',queued:'muted',pending:'muted'}[j.state]||'')));r.append(node('td',j.id),d,node('td',j.native||'—'));tab.append(r)}
  box.append(active.recent.length?tab:node('p','暂无任务'));
}
function clear(){epoch++;clearTimeout(timer);key='';selected='';latest=null;$('secret').value='';$('login').hidden=false;$('logout').hidden=$('board').hidden=true;$('notice').textContent='';for(let id of ['sites','metrics','detail'])$(id).replaceChildren()}
async function poll(){
 const seq=++epoch,abort=new AbortController(),stop=setTimeout(()=>abort.abort(),4500);
 try{
  const r=await fetch('/api/sites',{headers:{Authorization:'Bearer '+key},cache:'no-store',signal:abort.signal});
  if(seq!==epoch)return;
  if(r.status===401||r.status===403){clear();$('notice').textContent='密钥无效，请重新输入。';return}
  if(!r.ok)throw Error();
  let d=await r.json();if(seq!==epoch)return;
  render(d);$('notice').textContent='';$('login').hidden=true;$('board').hidden=$('logout').hidden=false
 }catch(e){if(seq===epoch){$('notice').textContent='监测中心暂时不可达，正在重连。';$('board').hidden=true}}
 finally{clearTimeout(stop);if(seq===epoch)timer=setTimeout(poll,5000)}
}
$('login').onsubmit=e=>{e.preventDefault();clearTimeout(timer);key=$('secret').value.trim();$('secret').value='';poll()};
$('logout').onclick=clear;
</script></body></html>"""
