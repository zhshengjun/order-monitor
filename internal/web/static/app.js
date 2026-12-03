const $ = s => document.querySelector(s);
const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt = (v, digits=4) => v === null || v === undefined ? '—' : Number(v).toLocaleString('zh-CN',{maximumFractionDigits:digits});
const date = v => v ? new Date(v).toLocaleString('zh-CN',{hour12:false}) : '等待首次同步';
let state, page=1, total=0, searching=false, searchPage=1, searchQuery='', settingsLoaded=false, refreshing=false;
const snapshotCache = new Map();
const snapshotIntervalMs = 10000;
const unselectedSnapshotIntervalMs = 10000;
const selectedSnapshotIntervalMs = 5000;
let selectedAccountId = null;
let selectedLeaderId=null, workspaceTab='accounts', leaderDetailTab='positions', selectedLeaderPage=1, leaderDetailRequest=0;
function nonzeroDecimal(value){if(typeof value!=='string'||!/^[-+]?\d+(?:\.\d+)?$/.test(value))throw new Error('账户数据格式异常');return /[1-9]/.test(value)}
async function loadAccountSnapshot(id,force=false){
 const key=String(id), now=Date.now(), old=snapshotCache.get(key);
 if(old?.promise)return old.promise;
 if(!force&&old&&now-old.attempt<snapshotIntervalMs)return old.data;
 const entry={...old,attempt:now,error:null};
 entry.promise=(async()=>{try{const d=await api('/api/futures-snapshot?'+new URLSearchParams({account_id:key}));
 if(!Array.isArray(d.balances)||!Array.isArray(d.positions))throw new Error('账户数据格式异常');
 const usdt=d.balances.find(x=>x.asset==='USDT');
 if(usdt){nonzeroDecimal(usdt.availableBalance);nonzeroDecimal(usdt.balance)}
 const count=d.positions.filter(x=>nonzeroDecimal(x.positionAmt)).length;
 entry.data={...d,usdt,count};entry.error=null;return entry.data;
 }catch(e){entry.error=e.message;throw e}finally{entry.promise=null;snapshotCache.set(key,entry)}})();
 snapshotCache.set(key,entry);return entry.promise;
}
let snapshotQueue=[],snapshotScheduled=false,refreshSoonTimer=null;
function refreshSoon(){clearTimeout(refreshSoonTimer);refreshSoonTimer=setTimeout(()=>refresh(),80)}
function scheduleSnapshots(){if(document.hidden||!state)return;for(const a of state.futures_accounts){const entry=snapshotCache.get(String(a.id)),interval=a.id===selectedAccountId?selectedSnapshotIntervalMs:unselectedSnapshotIntervalMs;if(entry?.promise||(entry&&Date.now()-entry.attempt<interval))continue;if(snapshotQueue.includes(a.id))continue;snapshotQueue.push(a.id)}if(snapshotQueue.length&&!snapshotScheduled){snapshotScheduled=true;setTimeout(runSnapshotQueue,0)}}
async function runSnapshotQueue(){snapshotScheduled=false;const pending=snapshotQueue;snapshotQueue=[];let changed=false;for(const id of pending){try{await loadAccountSnapshot(id,true);changed=true}catch{changed=true}}if(changed&&!document.hidden)refreshSoon()}
function decimalParts(value){if(value==null)return null;const match=String(value).match(/^([+-]?)(\d+)(?:\.(\d+))?$/);if(!match)return null;const fraction=match[3]||'';return {n:BigInt((match[1]==='-'?'-':'')+match[2]+fraction),d:10n**BigInt(fraction.length)}}
function formatMoney(value){const n=decimalParts(value);if(!n)return '—';const negative=n.n<0n,numerator=(negative?-n.n:n.n)*100n;let units=numerator/n.d;if((numerator%n.d)*2n>=n.d)units++;const whole=String(units/100n).replace(/\B(?=(\d{3})+(?!\d))/g,','),fraction=units%100n;return (negative&&units>0n?'-':'')+whole+(fraction?'.'+String(fraction).padStart(2,'0'):'')}
function formatPrice(value){return formatMoney(value)}
function splitDecimal(digits,places){const cut=digits.indexOf('.');const whole=(cut<0?digits:digits.slice(0,cut)).replace(/^0+(?=\d)/,'');let fraction=(cut<0?'':digits.slice(cut+1)).slice(0,places);fraction=fraction.replace(/0+$/,'');return [whole,fraction]}
function totalUnrealized(positions){let n=0n,d=1n;for(const p of positions){const x=decimalParts(p.unRealizedProfit);if(!x)return null;const scale=d>x.d?d:x.d;n=n*(scale/d)+x.n*(scale/x.d);d=scale}const negative=n<0n;if(negative)n=-n;const digits=String(n).padStart(String(d).length,'0'),places=String(d).length-1;return (negative?'-':'')+(places?digits.slice(0,-places)+'.'+digits.slice(-places):digits)}
function formatRatio(numeratorValue,denominatorValue){const pnl=decimalParts(numeratorValue),margin=decimalParts(denominatorValue);if(!pnl||!margin||margin.n<=0n)return '—';const negative=pnl.n<0n,numerator=(negative?-pnl.n:pnl.n)*margin.d*10000n,denominator=pnl.d*margin.n;let cents=numerator/denominator;if((numerator%denominator)*2n>=denominator)cents++;return (negative&&cents>0n?'-':'')+(cents/100n)+'.'+String(cents%100n).padStart(2,'0')+'%'}
function positionMarginUsage(initialMargin,walletBalance){
 const margin=decimalParts(initialMargin),wallet=decimalParts(walletBalance);
 if(!margin||!wallet||margin.n<0n||wallet.n<=0n)return {text:'—',status:'',className:''};
 const used=margin.n*wallet.d*100n,total=wallet.n*margin.d;
 const text=formatRatio(initialMargin,walletBalance);
 if(used>=total*20n)return {text,status:'⚠️',className:'negative'};
 if(used>total*10n)return {text,status:'',className:'warning'};
 return {text,status:'',className:'positive'};
}
function marginRatio(positions){const pct=positions.map(p=>{const maint=decimalParts(p.maintMargin),margin=decimalParts(p.isolatedMargin);const pnl=decimalParts(p.unRealizedProfit),init=decimalParts(p.positionInitialMargin);const used=margin&&margin.d>0n?margin:(init&&pnl?{n:init.n+pnl.n,d:init.d}:null);if(!maint||!used||used.n<=0n)return null;return Number((maint.n*1000000n/used.n))/10000});const values=pct.filter(v=>v!==null);if(!values.length)return null;return values.reduce((a,b)=>a>b?a:b,0)}
function positionRatioValue(helpId,text){
 const explanation=esc(document.getElementById(helpId).dataset.ratioHelp);
 return `<span class="desktop-ratio-value">${text}</span><button type="button" class="ratio-help mobile-ratio-value" data-ratio-help="${explanation}">${text}</button>`;
}
function renderSelectedAccount(){const account=state.futures_accounts.find(a=>a.id===selectedAccountId);const status=$('#positions-status'),body=$('#positions-body');$('#refresh-positions').disabled=!account;if(!account){$('#positions-title').textContent='持仓详情';$('#positions-subtitle').textContent='选择账户查看持仓';status.textContent='暂无账户，请添加合约 API 账号';body.innerHTML='';return}$('#positions-title').textContent=account.name+' · 持仓';$('#positions-subtitle').textContent='选中账户每 5 秒刷新 · 其他账户每 10 秒刷新 · 标记价格';const entry=snapshotCache.get(String(account.id));if(!entry?.data){status.textContent=entry?.error?'查询失败：'+entry.error:'正在加载账户数据…';status.className=entry?.error?'error position-status':'muted position-status';body.innerHTML='';return}const d=entry.data;const positions=d.positions.filter(p=>nonzeroDecimal(p.positionAmt));status.textContent=entry.error?'刷新失败：'+entry.error+' · 以下为上次成功数据（'+date(d.queried_at)+'）':'更新于 '+date(d.queried_at);status.className=entry.error?'error position-status':'muted position-status';body.innerHTML=positions.length?positions.map(p=>{const side=p.positionSide==='BOTH'?(String(p.positionAmt).startsWith('-')?'SHORT':'LONG'):p.positionSide;const usage=positionMarginUsage(p.positionInitialMargin,d.usdt?.balance),pnl=Number(p.unRealizedProfit),cls=Number.isFinite(pnl)?pnl>=0?'positive':'negative':'';return `<tr><td data-label="交易对 / 方向"><span class="pair-side"><strong>${esc(p.symbol)}</strong><span class="tag ${side==='LONG'?'long':'short'}">${side==='LONG'?'多':side==='SHORT'?'空':esc(side)}</span></span></td><td data-label="杠杆">${p.leverage==null?'—':esc(p.leverage)+'×'}</td><td data-label="数量">${positionQuantityTrigger(p.symbol,side,p.positionAmt)}</td><td data-label="开仓均价">${formatPrice(p.entryPrice)}</td><td data-label="标记价格">${formatPrice(p.markPrice)}</td><td data-label="未实现盈亏" class="${cls}">${formatMoney(p.unRealizedProfit)}</td><td data-label="盈亏比例" class="${cls}">${positionRatioValue('position-pnl-help',esc(formatRatio(p.unRealizedProfit,p.positionInitialMargin)))}</td><td data-label="持仓初始保证金">${formatMoney(p.positionInitialMargin)}</td><td data-label="保证金占比"><span class="${usage.className}">${positionRatioValue('position-margin-help',esc(usage.text+(usage.status?" "+usage.status:"")))}</span></td><td data-label="强平价格">${formatPrice(p.liquidationPrice)}</td></tr>`}).join(''):'<tr class="positions-empty"><td colspan="10"><div class="empty">当前账户没有持仓</div></td></tr>';refreshAttributionTooltip()}


const expandedBindings = new Set();
let reorderDrag=null, reorderSaving=false, suppressSortClick=false;
const leaderTogglePending=new Set(),leaderNotificationPending=new Set(),leaderDeletePending=new Set();
let recordScope=null, recordsRequest=0;
async function saveOrder(kind,id,relative,side,restoreFocus=false){if(reorderSaving)return;reorderSaving=true;try{await api('/api/display-order',{kind,id:String(id),relative_id:String(relative),side});}catch(e){toast('排序未保存：'+e.message)}finally{reorderSaving=false;await refresh();if(restoreFocus)document.querySelector(`[data-sort-kind="${kind}"][data-sort-id="${CSS.escape(String(id))}"]`)?.focus()}}
function clearDragMarker(){document.querySelectorAll('.dragging,.drop-before,.drop-after').forEach(e=>e.classList.remove('dragging','drop-before','drop-after'))}
function setupOrdering(selector){const list=$(selector);list.addEventListener('keydown',e=>{if(e.key!=='ArrowLeft'&&e.key!=='ArrowRight')return;const card=e.target.closest('[data-sort-kind]');if(!card||e.target.closest('button:not(.account-name),a,input,select')||reorderSaving)return;e.preventDefault();const kind=card.dataset.sortKind,id=card.dataset.sortId,items=kind==='accounts'?state.futures_accounts:state.targets,index=items.findIndex(x=>String(x.id)===id),next=index+(e.key==='ArrowLeft'?-1:1);if(index<0||next<0||next>=items.length)return;saveOrder(kind,id,items[next].id,next<index?'before':'after',true)});
list.addEventListener('click',e=>{if(suppressSortClick){e.preventDefault();e.stopImmediatePropagation();suppressSortClick=false}},true);
list.addEventListener('pointerdown',e=>{const card=e.target.closest('[data-sort-kind]');if(e.pointerType!=='mouse'||!card||e.target.closest('button:not(.account-name),a,input,select')||reorderSaving||e.button!==0)return;e.preventDefault();card.setPointerCapture(e.pointerId);reorderDrag={pointer:e.pointerId,kind:card.dataset.sortKind,id:card.dataset.sortId,card,startX:e.clientX,startY:e.clientY,moved:false,target:null,side:null}});
list.addEventListener('dragstart',e=>e.preventDefault());
list.addEventListener('pointermove',e=>{const d=reorderDrag;if(!d||d.pointer!==e.pointerId)return;if(!d.moved&&Math.hypot(e.clientX-d.startX,e.clientY-d.startY)<6)return;if(!d.moved){const rect=d.card.getBoundingClientRect();d.ghost=d.card.cloneNode(true);d.ghost.classList.add('drag-ghost');Object.assign(d.ghost.style,{left:rect.left+'px',top:rect.top+'px',width:rect.width+'px',height:rect.height+'px'});document.body.appendChild(d.ghost);d.card.classList.add('dragging')}d.moved=true;d.ghost.style.transform=`translate(${e.clientX-d.startX}px,${e.clientY-d.startY}px)`;const target=document.elementFromPoint(e.clientX,e.clientY)?.closest('[data-sort-kind]');list.querySelectorAll('.drop-before,.drop-after').forEach(el=>el.classList.remove('drop-before','drop-after'));d.target=null;if(!target||target.dataset.sortKind!==d.kind||target.dataset.sortId===d.id)return;const rect=target.getBoundingClientRect();d.side=e.clientX<rect.left+rect.width/2?'before':'after';d.target=target.dataset.sortId;target.classList.add('drop-'+d.side)});
function finish(e,cancelled){const d=reorderDrag;if(!d||d.pointer!==e.pointerId)return;reorderDrag=null;if(d.ghost)d.ghost.remove();clearDragMarker();if(d.moved){suppressSortClick=true;setTimeout(()=>{suppressSortClick=false},0)}if(!cancelled&&d.moved&&d.target)saveOrder(d.kind,d.id,d.target,d.side);else refresh()}
list.addEventListener('pointerup',e=>finish(e,false));list.addEventListener('pointercancel',e=>finish(e,true));}
function toast(message){$('#toast').textContent=message;$('#toast').hidden=false;clearTimeout(toast.timer);toast.timer=setTimeout(()=>$('#toast').hidden=true,5000)}
async function api(path, body){const response=await fetch(path,body===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const data=await response.json();if(!response.ok){if(response.status===401)showLogin();const error=new Error(data.error||'请求失败');error.code=data.code;throw error}return data}
function image(url){try{const u=new URL(url);if(u.protocol==='https:')return `<img class="avatar" src="${esc(u.href)}" alt="" draggable="false">`}catch{}return '<span class="avatar"></span>'}
function leaderImage(t){const avatar=image(t.detail.avatarUrl);return avatar.startsWith('<span')?`<span class="avatar leader-avatar-fallback">${esc(Array.from(t.name||'?')[0])}</span>`:avatar}
function confirmLeaderDelete(name){const dialog=$('#confirm-leader-delete');$('#confirm-leader-delete-description').textContent='删除 '+name+' 后，相关记录和配置将被删除，此操作无法撤销。';dialog.returnValue='';return new Promise(resolve=>{dialog.addEventListener('close',()=>resolve(dialog.returnValue==='confirm'),{once:true});dialog.showModal()})}
function fillSettings(s){const form=$('#settings-form');for(const key of Object.keys(s)){const el=form.elements.namedItem(key);if(!el)continue;if(el.type==='checkbox')el.checked=s[key];else el.value=s[key]}$('#tg-configured').textContent=s.telegram_token_configured?'（已配置）':'（未配置）';$('#bark-configured').textContent=s.bark_key_configured?'（已配置）':'（未配置）';settingsLoaded=true}
function accountLeadBadge(account){
 if(!account.lead_portfolio_id)return '';
 const count=account.lead_copy_count??'—';
 const limit=account.lead_copy_count!=null&&account.lead_copy_limit!=null?' / '+account.lead_copy_limit:'';
 const aum=account.lead_copy_aum?formatMoney(account.lead_copy_aum)+' USDT':'—';
 const details=`Binance 跟单人数：${count}${limit}
跟单总额：${aum}`;
 return `<button type="button" class="account-lead-label" aria-label="带单账户统计" data-ratio-help="${esc(details)}">带单</button>`;
}
function renderAccountCards(markup){
 const list=$('#account-list'), template=document.createElement('template');
 template.innerHTML=markup;
 const cards=new Map([...list.querySelectorAll('[data-select-account]')].map(card=>[card.dataset.selectAccount,card]));
 if(!state.futures_accounts.length){list.replaceChildren(template.content);return}
 list.querySelector('.empty')?.remove();
 let index=0;
 for(const next of [...template.content.children]){
  const id=next.dataset.selectAccount;
  const card=cards.get(id)||next;
  cards.delete(id);
  if(card!==next){
   card.className=next.className;
   card.setAttribute('aria-label',next.getAttribute('aria-label'));
   for(const selector of ['.account-tile-name','.account-summary']){
    const current=card.querySelector(selector), updated=next.querySelector(selector);
    if(current.innerHTML!==updated.innerHTML)current.innerHTML=updated.innerHTML;
   }
  }
  const symbol=card.querySelector('.account-symbol');
  const letter=next.querySelector('.account-symbol').textContent;
  const avatarURL=next.dataset.avatarUrl;
  if(symbol.dataset.avatarUrl!==avatarURL){
   symbol.dataset.avatarUrl=avatarURL;symbol.innerHTML=esc(letter)+(avatarURL?image(avatarURL):'');
  }else if(symbol.firstChild?.nodeType===Node.TEXT_NODE){
   symbol.firstChild.data=letter;
  }
  if(list.children[index]!==card)list.insertBefore(card,list.children[index]||null);
  index++;
 }
 for(const card of cards.values())card.remove();
}
async function refresh(){if(refreshing||reorderDrag||reorderSaving||$('#dashboard').hidden)return;refreshing=true;try{const latest=await api('/api/state');if(reorderDrag||reorderSaving)return;state=latest;if(!state.futures_accounts.some(a=>a.id===selectedAccountId))selectedAccountId=state.futures_accounts[0]?.id??null;if(!state.targets.some(t=>String(t.id)===selectedLeaderId))selectedLeaderId=state.targets.length?String(state.targets[0].id):null;$('#leader-count').textContent=state.targets.length+' 位';$('#active-count').textContent=state.targets.filter(t=>t.enabled).length;$('#interval-stat').textContent='持续轮询';$('#pending-count').textContent=state.notifications.pending||0;$('#updated-stat').textContent=new Date().toLocaleTimeString('zh-CN',{hour12:false});if(!settingsLoaded)fillSettings(state.settings);$('#monitor-summary').textContent=`每个带单员独立持续轮询 · 每页 ${state.settings.page_size} 条`;$('#notification-summary').textContent=`Telegram ${state.settings.telegram_enabled?'已启用':'未启用'} · Bark ${state.settings.bark_enabled?'已启用':'未启用'}`;
const notice=$('#notify-warning');const errors=state.notification_errors;const unresolved=state.unresolved_orders||[];const warnings=[];if(errors.length)warnings.push('通知发送失败，正在重试：'+errors.map(e=>`${e.channel}：${e.error}（已尝试 ${e.attempts} 次）`).join('、'));if(unresolved.length)warnings.push('订单结果待确认，系统继续处理其他跟单：'+unresolved.map(e=>`${e.account_name} / ${e.target_name} / ${e.symbol}（${e.error||'正在查询'}）`).join('、'));for(const x of state.unresolved_manual_closes||[])warnings.push(`${x.account_name} / ${x.symbol} 手动平仓结果待确认：${x.error||'正在查询'}；对应数量已预留，其他跟单继续`);const alerts=(state.active_alerts||[]);if(alerts.length)warnings.push('活动告警：'+alerts.map(a=>`[${a.severity}] ${a.title}：${a.message}`).join('、'));const untrusted=(state.virtual_trust||[]).filter(x=>!Number(x.trusted));if(untrusted.length)warnings.push('虚拟仓位不可信：'+untrusted.map(x=>{const t=(state.targets||[]).find(y=>y.id===x.target_id);return (t?t.name:x.target_id)+' / '+x.reason}).join('、')+'；带单减仓超过本地记录时不会自动全平，请核对');notice.hidden=!warnings.length;notice.textContent=warnings.join('；');
$('#targets').innerHTML=state.targets.length?state.targets.map(t=>`<article class="leader-card ${String(t.id)===selectedLeaderId?'selected':''}" data-select-leader="${esc(t.id)}" data-sort-kind="targets" data-sort-id="${esc(t.id)}" tabindex="0" aria-label="${esc(t.name)}，${t.enabled?'监听中':'已暂停'}，可拖动或使用方向键排序" title="按住卡片拖动排序"><div class="leader-circle ${t.enabled?'is-active':''}">${leaderImage(t)}<button type="button" class="leader-name" data-select-leader-button="${esc(t.id)}" aria-pressed="${String(t.id)===selectedLeaderId}" title="查看 ${esc(t.name)} 的持仓和订单">${esc(t.name)}</button>${t.error?`<span class="leader-state error" title="${esc(t.error)}">实时采集异常</span>`:`<span class="leader-state ${t.enabled?'active':''}">${t.enabled?'监听中':'已暂停'}</span>`}<span class="leader-balance"><small>带单余额</small><strong>${formatMoney(t.balance)}</strong></span><div class="leader-actions"><span class="leader-monitor-label">监听</span><button type="button" class="switch ${t.enabled?'on':''}" role="switch" aria-checked="${!!t.enabled}" aria-label="${esc(t.name)}监听开关" data-leader-toggle="${esc(t.id)}" data-enabled="${t.enabled?'1':'0'}" ${leaderTogglePending.has(String(t.id))?'disabled':''}></button><span class="leader-monitor-label">通知</span><button type="button" class="switch ${t.notifications_enabled!==0?'on':''}" role="switch" aria-checked="${t.notifications_enabled!==0}" aria-label="${esc(t.name)}通知开关" data-leader-notifications="${esc(t.id)}" data-enabled="${t.notifications_enabled!==0?'1':'0'}" ${leaderNotificationPending.has(String(t.id))?'disabled':''}></button><button type="button" class="quiet leader-card-delete" data-leader-delete="${esc(t.id)}" aria-label="删除带单员 ${esc(t.name)}" ${leaderDeletePending.has(String(t.id))?'disabled':''}>删除</button></div></div></article>`).join(''):'<div class="empty">暂无带单员，点击添加</div>';
renderAccountCards(state.futures_accounts.length?state.futures_accounts.map(a=>{const linked=state.copy_bindings.filter(b=>b.account_id===a.id).length;const active=state.copy_live.filter(b=>b.account_id===a.id&&b.enabled).length;const health=(state.account_health||[]).find(h=>h.account_id===a.id);const apiWarn=health&&health.ok!==null&&health.ok!==undefined&&!Number(health.ok)?' · API 异常':'';const risk=(state.account_risk||[]).find(r=>r.account_id===a.id),snap=snapshotCache.get(String(a.id)),snapData=snap?.data;const ratio=risk?Number(risk.ratio):(snapData?marginRatio(snapData.positions.filter(p=>nonzeroDecimal(p.positionAmt))):null);const ratioClass=ratio===null||!Number.isFinite(ratio)?'':ratio>=80?'negative':ratio>=60?'warning':'positive';const multi=risk&&Number(risk.multi_assets)?'（多资产）':'';const ratioText=ratio===null||!Number.isFinite(ratio)?'—':ratio.toFixed(2)+'%'+multi;return `<article class="account-tile ${a.id===selectedAccountId?'selected':''}" data-select-account="${a.id}" data-avatar-url="${esc(a.lead_portfolio_id?a.lead_avatar_url:'')}" data-sort-kind="accounts" data-sort-id="${a.id}" tabindex="0" aria-label="${esc(a.name)}，可拖动或使用方向键排序" title="按住卡片拖动排序"><div class="account-tile-head"><div class="account-symbol">${esc(a.name.slice(0,1).toUpperCase())}</div><div class="account-tile-name"><div class="account-tile-title"><button class="account-name" type="button" data-choose-account="${a.id}" aria-pressed="${a.id===selectedAccountId}">${esc(a.name)}</button>${accountLeadBadge(a)}</div><small>${active?'跟单 '+active+' 位':'未跟单'} · 关联 ${linked} 位${apiWarn}</small></div><button type="button" class="row-action account-config-action" data-bindings="${a.id}">配置</button></div><div class="account-summary">${(()=>{const snap=snapshotCache.get(String(a.id));if(!snap)return '<span>账户数据加载中…</span>';if(snap.error)return `<span class="summary-error">查询失败：${esc(snap.error)}</span>`;if(!snap.data)return '<span>账户数据加载中…</span>';const d=snap.data,pnl=totalUnrealized(d.positions.filter(p=>nonzeroDecimal(p.positionAmt))),pnlClass=pnl===null?'':pnl.startsWith('-')?'negative':'positive';const walletText=formatMoney(d.usdt?.balance),availableText=formatMoney(d.usdt?.availableBalance),pnlText=formatMoney(pnl);return `<div class="account-funds">
  <div><span>钱包</span><b>${walletText}</b></div>
  <div><span>可用</span><b>${availableText}</b></div>
</div><dl class="account-indicators">
  <div><dt>浮盈亏</dt><dd class="${pnlClass}">${pnlText}</dd></div>
  <div><dt>保证金比率</dt><dd class="${ratioClass}" title="维持保证金 ÷ 保证金余额">${ratioText}</dd></div>
  <div><dt>持仓</dt><dd>${d.count} 个</dd></div>
</dl>`})()}</div><div class="account-tile-actions"><button class="row-action" data-account-records="${a.id}">跟单记录</button></div></article>`}).join(''):'<div class="empty">暂无合约账户，点击添加</div>');

renderSelectedAccount();if(workspaceTab==='leaders')loadSelectedLeader();else loadInlineCopyRecords();if($('#records-dialog').open&&recordScope)await loadEvents();scheduleSnapshots();}catch(e){toast(e.message)}finally{refreshing=false}}
async function loadEvents(){if(!recordScope)return;const request=++recordsRequest;const scope={...recordScope},currentPage=page;const params=scope.type==='target'?new URLSearchParams({page:currentPage,target:scope.id,kind:$('#filter-kind').value||'leader',limit:10}):new URLSearchParams({page:currentPage,account_id:scope.id});const data=await api((scope.type==='target'?'/api/events?':'/api/copy-tasks?')+params);if(request!==recordsRequest||!recordScope||recordScope.type!==scope.type||recordScope.id!==scope.id||currentPage!==page)return;total=data.total;const perPage=scope.type==='target'?10:50;$('#events').innerHTML=data.list.length?data.list.map(scope.type==='target'?eventRow:copyTaskRow).join(''):'<tr><td colspan="8"><div class="empty">暂无记录</div></td></tr>';if(scope.type==='account')loadCopyPnl(data.list,scope.id,request);$('#page-info').textContent=`${scope.type==='target'?({'leader':'交易及划转记录','order':'交易记录','transfer':'划转记录'}[params.get('kind')]||'记录'):'跟单记录'}共 ${total} 条 · 第 ${page} / ${Math.max(1,Math.ceil(total/perPage))} 页`;$('#prev').disabled=page<=1;$('#next').disabled=page*perPage>=total}
function directionTag(direction, side){const text=String(direction||'');const action=text.startsWith('开')?'open':text.startsWith('平')?'close':'';const position=side==='LONG'?'long':side==='SHORT'?'short':'';return `<span class="tag trade-direction ${position} ${action}">${esc(text)}</span>`}
function formatDiscovery(ms){return ms===null||ms===undefined?'-':`${(Number(ms)/1000).toFixed(3)} 秒`}
const copyPnlCache=new Map();
async function loadCopyPnl(rows,accountId,request){for(const row of rows){if(request!==recordsRequest||!recordScope||recordScope.type!=='account')return;if(!['close','unmatched_close'].includes(row.action)||!['filled','finished'].includes(row.state)||!(Number(row.result?.executedQty)>0))continue;const cell=document.querySelector(`[data-copy-pnl="${CSS.escape(String(row.id))}"]`);if(!cell)continue;try{const key=String(accountId)+':'+row.id;let pending=copyPnlCache.get(key);if(!pending){pending=api('/api/copy-task-pnl?'+new URLSearchParams({account_id:accountId,task_id:row.id}));copyPnlCache.set(key,pending);pending.catch(()=>copyPnlCache.delete(key))}const data=await pending;if(request!==recordsRequest)return;cell.textContent=data.pnl===null?'—':formatMoney(data.pnl)+' '+data.asset;if(data.pnl!==null)cell.classList.add(Number(data.pnl)<0?'negative':'positive');cell.title='本笔已实现盈亏，不含手续费和资金费';}catch{if(request!==recordsRequest)return;cell.textContent='查询失败';}}}
function copyTaskRow(x){const b=x.body,r=x.result||{},status=({pending:'待执行',submitted:'待确认',filled:'已成交',finished:'已结束',skipped:'已跳过',cancelled:'已取消'})[x.state]||x.state;return `<tr><td>${esc(date(x.created))}<small>${esc(x.target_name||x.target_id)}</small><small>发现延迟 ${formatDiscovery(x.discovery_delay_ms)}</small></td><td><strong>${esc(b.symbol)}</strong><small>${esc(b.positionSide)}</small></td><td>${directionTag(b.direction||({'BUYLONG':'开多','SELLLONG':'平多','SELLSHORT':'开空','BUYSHORT':'平空'})[(b.side||'')+(b.positionSide||'')]||b.side,b.positionSide)}</td><td>${esc(x.planned_quantity??'—')}<small>成交 ${esc(r.executedQty??'—')}</small></td><td>${formatMoney(x.wallet_balance)}<small>${esc(x.asset||'USDT')} 钱包余额 · 可用 ${formatMoney(x.available_balance)}</small></td><td>${esc(status)}<small>${esc(x.error||r.status||'')}</small></td><td data-copy-pnl="${esc(x.id)}">${['close','unmatched_close'].includes(x.action)&&['filled','finished'].includes(x.state)&&Number(r.executedQty)>0?'查询中…':'—'}</td><td>${x.state==='submitted'?`<button type="button" class="row-action" data-resolve-copy="${esc(x.id)}">核对结束</button>`:esc(r.orderId??'—')}</td></tr>`}
function openRecords(type,id,name){recordScope={type,id:String(id)};page=1;$('#records-title').textContent=name+(type==='target'?' · 带单记录':' · 跟单记录');$('#records-subtitle').textContent=type==='target'?'该带单员的交易操作和资金划转':'';$('#records-subtitle').hidden=type!=='target';$('#records-tip').textContent=type==='target'?'按类型筛选':'仅显示此账户的跟单任务';$('#filter-kind').hidden=type!=='target';$('#filter-kind').value='';$('#records-head').innerHTML=type==='target'?'<tr><th>时间</th><th>币种 / 类型</th><th>方向</th><th>成交数量</th><th>成交均价</th><th>成交金额</th><th>盈亏 / 账户</th></tr>':'<tr><th>时间 / 带单员</th><th>币种</th><th>方向</th><th>计划 / 成交数量</th><th>下单前资金</th><th>状态</th><th><button type="button" class="ratio-help" data-ratio-help="平仓显示本笔已实现盈亏，不含手续费和资金费。">已实现盈亏</button></th><th>订单号</th></tr>';$('#events').innerHTML='<tr><td colspan="7" class="muted">加载中…</td></tr>';$('#records-dialog').showModal();loadEvents().catch(e=>toast(e.message))}
function eventRow(e){const b=e.body;const time=`<td>${esc(date(e.stamp))}<small>${esc(e.name)}${e.historical?' · 历史基线':''}</small>${e.kind==='order'?`<small>发现延迟 ${formatDiscovery(e.discovery_delay_ms)}</small>`:''}</td>`;if(e.kind==='copy')return `<tr>${time}<td>跟单结果</td><td colspan="5">${esc(b.message)}</td></tr>`;if(e.kind==='order'){const pnl=b.direction==='开多'||b.direction==='开空'?'-':b.totalPnl;const pnlClass=pnl==null||pnl===''||pnl==='-'?'':Number(pnl)<0?'negative':'positive';return `<tr>${time}<td><strong>${esc(b.symbol)}</strong><small>${esc(b.type)}${b.updated?' · 记录更新':''}</small></td><td>${directionTag(b.direction,b.positionSide)}</td><td>${fmt(b.executedQty,8)}<small>${esc(b.baseAsset)}</small></td><td>${formatPrice(b.avgPrice)}</td><td>${formatMoney(b.notional)}<small>${esc(b.quoteAsset)}</small></td><td class="${pnlClass}">${pnl==null||pnl===''?'—':esc(pnl)}</td></tr>`;}
const label={LEAD_WITHDRAW:'转出',LEAD_DEPOSIT:'转入',LEAD_INVEST:'初始投入'}[b.transType]||b.transType;return `<tr>${time}<td>${esc(b.coin)}<small>资金划转</small></td><td><span class="tag">${esc(label)}</span></td><td>—</td><td>—</td><td>${formatMoney(b.amount)}<small>${esc(b.coin)}</small></td><td>${esc(b.from)}<small>→ ${esc(b.to)}</small></td></tr>`}
$('#login-form').addEventListener('submit',async e=>{e.preventDefault();try{await api('/api/login',{token:$('#token').value});$('#token').value='';$('#login').hidden=true;$('#dashboard').hidden=false;settingsLoaded=false;await refresh()}catch(e){toast(e.message)}});
function showLogin(){
 for(const id of ['#login-token-dialog','#settings-dialog','#settings-menu-dialog'])$(id).close();
 snapshotCache.clear();selectedAccountId=null;$('#dashboard').hidden=true;$('#login').hidden=false}
$('#logout').addEventListener('click',async()=>{await api('/api/logout',{});showLogin()});
const loginTokenForm=$('#login-token-form'),loginTokenDialog=$('#login-token-dialog');
$('#open-login-token').addEventListener('click',()=>{loginTokenForm.reset();loginTokenDialog.showModal()});
$('#close-login-token').addEventListener('click',()=>loginTokenDialog.close());
loginTokenDialog.addEventListener('close',()=>loginTokenForm.reset());
loginTokenForm.addEventListener('submit',async e=>{
 e.preventDefault();
 const {current_token,new_token,confirm_token}=loginTokenForm.elements;
 if(new_token.value!==confirm_token.value){toast('两次输入的新 Token 不一致');return}
 const submit=loginTokenForm.querySelector('button[type="submit"]');
 submit.disabled=true;
 try{
  await api('/api/login-token',{current_token:current_token.value,new_token:new_token.value});
  showLogin();toast('Token 已修改，请使用新 Token 登录');
 }catch(err){
  if($('#login').hidden===false)loginTokenDialog.close();
  toast(err.message);
 }finally{submit.disabled=false}
});
const settingsMenuDialog=$('#settings-menu-dialog');
$('#open-settings-menu').addEventListener('click',()=>settingsMenuDialog.showModal());
$('#close-settings-menu').addEventListener('click',()=>settingsMenuDialog.close());
setupOrdering('#targets');setupOrdering('#account-list');
$('#targets').addEventListener('click',async e=>{
 const notice=e.target.closest('[data-leader-notifications]');
 if(notice){
  const id=notice.dataset.leaderNotifications;
  if(leaderNotificationPending.has(id))return;
  leaderNotificationPending.add(id);notice.disabled=true;
  const enabled=notice.dataset.enabled==='0';
  try{
   await api('/api/leader-notifications',{id,enabled});
   const target=state.targets.find(t=>String(t.id)===id);if(target)target.notifications_enabled=enabled?1:0;
   notice.dataset.enabled=enabled?'1':'0';notice.classList.toggle('on',enabled);notice.setAttribute('aria-checked',String(enabled));
   toast(enabled?'通知已开启':'通知已关闭');
   leaderNotificationPending.delete(id);await refresh();
  }catch(err){toast('保存失败：'+err.message)}
  finally{leaderNotificationPending.delete(id);notice.disabled=false;const current=document.querySelector(`[data-leader-notifications="${CSS.escape(id)}"]`);if(current)current.disabled=false}
  return;
 }
 const toggle=e.target.closest('[data-leader-toggle]');
 if(toggle){const id=toggle.dataset.leaderToggle;if(leaderTogglePending.has(id))return;leaderTogglePending.add(id);toggle.disabled=true;const enabled=toggle.dataset.enabled==='0';try{await api('/api/toggle',{id,enabled});const target=state.targets.find(t=>String(t.id)===id);if(target)target.enabled=enabled?1:0;toggle.dataset.enabled=enabled?'1':'0';toggle.classList.toggle('on',enabled);toggle.setAttribute('aria-checked',String(enabled));toast(enabled?'监听已开启，正在等待下一次采集':'监听已关闭，自动跟单也已关闭');leaderTogglePending.delete(id);await refresh()}catch(err){toast('保存失败：'+err.message)}finally{leaderTogglePending.delete(id);toggle.disabled=false;const current=document.querySelector(`[data-leader-toggle="${CSS.escape(id)}"]`);if(current)current.disabled=false}return}
 const deletion=e.target.closest('[data-leader-delete]');
 if(deletion){const id=deletion.dataset.leaderDelete,target=state.targets.find(t=>String(t.id)===id);if(!target||leaderDeletePending.has(id)||!await confirmLeaderDelete(target.name))return;leaderDeletePending.add(id);deletion.disabled=true;try{await api('/api/delete-target',{id});leaderDeletePending.delete(id);await refresh();toast('已删除')}catch(err){toast('删除失败：'+err.message)}finally{leaderDeletePending.delete(id);deletion.disabled=false;const current=document.querySelector(`[data-leader-delete="${CSS.escape(id)}"]`);if(current)current.disabled=false}return}
 const selection=e.target.closest('[data-select-leader]');if(!selection)return;selectedLeaderId=String(selection.dataset.selectLeader);selectedLeaderPage=1;resetLeaderDetail();document.querySelectorAll('#targets [data-select-leader]').forEach(el=>{const active=el.dataset.selectLeader===selectedLeaderId;el.classList.toggle('selected',active);el.querySelector('[data-select-leader-button]')?.setAttribute('aria-pressed',String(active))});loadSelectedLeader();
});
$('#config-content').addEventListener('click',async e=>{const save=e.target.closest('[data-save-multiplier]');if(save){const input=save.closest('.config-line').querySelector('[data-multiplier-input]');if(!input.reportValidity())return;save.disabled=true;try{await api('/api/copy-multiplier',{account_id:Number(save.dataset.multiplierAccount),target_id:save.dataset.saveMultiplier,multiplier:input.value});const binding=state.copy_bindings.find(x=>x.account_id===Number(save.dataset.multiplierAccount)&&String(x.target_id)===save.dataset.saveMultiplier);if(binding)binding.multiplier=input.value;toast('倍数已保存，对之后的新跟单生效')}catch(err){toast('保存失败：'+err.message)}finally{save.disabled=false}return}const deletion=e.target.closest('[data-delete-target],[data-delete-account]');if(deletion){const isTarget=!!deletion.dataset.deleteTarget,id=isTarget?deletion.dataset.deleteTarget:Number(deletion.dataset.deleteAccount);if(!confirm('确定删除该'+(isTarget?'带单员':'跟单账户')+'？相关记录和配置将被删除。'))return;deletion.disabled=true;try{try{await api(isTarget?'/api/delete-target':'/api/delete-account',{id})}catch(err){if(isTarget||err.code!=='account_delete_confirmation_required')throw err;if(!confirm('该账户仍有跟单持仓归属。继续会删除本地账户、配置和跟单记录，并停止管理这些仓位。币安上的实际持仓和订单将保留。确定继续？'))return;await api('/api/delete-account',{id,confirm_positions:true})}if(!isTarget)snapshotCache.delete(String(id));$('#config-dialog').close();await refresh();toast('已删除')}catch(err){toast('删除失败：'+err.message)}finally{deletion.disabled=false}return}const edit=e.target.closest('[data-edit-account]');if(edit){const a=state.futures_accounts.find(x=>x.id===Number(edit.dataset.editAccount));if(a){$('#config-dialog').close();openAccountForm(a)}return}const button=e.target.closest('[data-toggle], [data-copy-account]');if(!button)return;button.disabled=true;try{if(button.dataset.toggle){const enabled=button.dataset.enabled==='0',status=$('#monitor-toggle-status');status.className='muted';status.textContent='正在保存…';await api('/api/toggle',{id:button.dataset.toggle,enabled});button.dataset.enabled=enabled?'1':'0';button.classList.toggle('on',enabled);button.setAttribute('aria-checked',String(enabled));const target=state.targets.find(t=>String(t.id)===button.dataset.toggle);if(target)target.enabled=enabled?1:0;const badge=$('#monitor-toggle-label');if(badge){badge.textContent=enabled?'监听中':'已暂停';badge.classList.toggle('active',enabled)}status.textContent=enabled?'监听已开启，正在等待下一次采集':'监听已关闭，自动跟单也已关闭';toast(status.textContent)}else{const enabled=button.dataset.copyActive!=='1';await api('/api/copy-live',{account_id:Number(button.dataset.copyAccount),target_id:button.dataset.copyTarget,enabled});button.dataset.copyActive=enabled?'1':'0';button.classList.toggle('on',enabled);button.setAttribute('aria-checked',String(enabled));const label=button.parentElement.querySelector('.copy-toggle-label');if(label)label.textContent=enabled?'跟单已开启':'跟单已关闭';const badge=button.closest('.copy-leader')?.querySelector('.copy-live-status');if(badge){badge.textContent=enabled?'跟单中':'未开启';badge.classList.toggle('active',enabled)}toast(enabled?'市价自动跟单已开启':'跟单已关闭')}await refresh()}catch(err){const status=$('#monitor-toggle-status');if(status){status.className='error';status.textContent='保存失败：'+err.message}toast('保存失败：'+err.message)}finally{button.disabled=false}});
$('#config-content').addEventListener('change',async e=>{const el=e.target;if(!el.dataset.account)return;el.disabled=true;try{await api('/api/copy-binding',{account_id:Number(el.dataset.account),target_id:el.dataset.target,selected:el.checked});await refresh();renderAccountConfig(Number(el.dataset.account))}catch(err){el.checked=!el.checked;toast(err.message)}finally{el.disabled=false}});
const searchDialog=$('#search-dialog');
let searchSession=0;
function openLeaderSearch(accountMode=false){
 searchSession++;searching=false;searchPage=1;searchQuery='';
 searchDialog.dataset.accountMode=accountMode?'true':'false';
 $('#search-title').textContent=accountMode?'选择带单组合':'添加带单对象';
 $('#query').value='';$('#search-results').textContent=accountMode?'按昵称搜索并选择带单组合。':'搜索公开带单对象，添加后自动开始监听。';
 $('#search-page').textContent='';$('#search-prev').disabled=true;$('#search-next').disabled=true;
 searchDialog.showModal();$('#query').focus();
}
$('#open-search').addEventListener('click',()=>openLeaderSearch());
$('#choose-account-leader').addEventListener('click',()=>openLeaderSearch(true));
$('#close-search').addEventListener('click',()=>searchDialog.close());
searchDialog.addEventListener('close',()=>{if(!searchDialog.open){searchSession++;searching=false}});
async function search(){
 if(searching)return;
 searching=true;
 const session=searchSession, accountMode=searchDialog.dataset.accountMode==='true';
 $('#search-results').innerHTML='<p class="muted">正在搜索…</p>';
 try{
  const data=await api('/api/search?'+new URLSearchParams({q:searchQuery,page:searchPage}));
  if(session!==searchSession||!searchDialog.open)return;
  $('#search-results').innerHTML=data.list.length?data.list.map(t=>{
   const id=esc(t.leadPortfolioId), added=state.targets.some(x=>x.id===t.leadPortfolioId);
   const action=accountMode?`<button data-select-portfolio="${id}">选择</button>`:`<button data-add="${id}" ${added?'disabled':''}>${added?'已添加':'添加'}</button>`;
   return `<article class="result">${image(t.avatarUrl)}<div class="info"><strong>${esc(t.nickname)}</strong><small>30 天盈亏 ${formatMoney(t.pnl)} USDT · ROI ${fmt(t.roi,2)}%</small><small>跟单人数 ${esc(t.currentCopyCount)} / ${esc(t.maxCopyCount)}</small></div>${action}</article>`;
  }).join(''):'<p class="muted">没有找到匹配的带单对象。</p>';
  $('#search-page').textContent=`第 ${searchPage} 页 · 共 ${data.total} 个`;
  $('#search-prev').disabled=searchPage===1;$('#search-next').disabled=searchPage*20>=data.total;
 }catch(e){if(session===searchSession&&searchDialog.open)$('#search-results').textContent=e.message}
 finally{if(session===searchSession)searching=false}
}
$('#search-form').addEventListener('submit',e=>{e.preventDefault();searchQuery=$('#query').value.trim();searchPage=1;search()});$('#search-prev').addEventListener('click',()=>{searchPage--;search()});$('#search-next').addEventListener('click',()=>{searchPage++;search()});
$('#search-results').addEventListener('click',async e=>{const selection=e.target.closest('[data-select-portfolio]');if(selection){$('#account-form').elements.lead_portfolio_id.value=selection.dataset.selectPortfolio;searchDialog.close();return}const button=e.target.closest('[data-add]');if(!button)return;button.disabled=true;try{await api('/api/targets',{id:button.dataset.add});button.textContent='已添加';toast('已添加，正在同步历史');await refresh()}catch(e){button.disabled=false;toast(e.message)}});
$('#settings-form').addEventListener('submit',async e=>{e.preventDefault();const form=e.target;const data={};for(const el of form.elements){if(el.name)data[el.name]=el.type==='checkbox'?el.checked:el.value}data.page_size=Number(data.page_size);if(data.interval!==undefined)data.interval=Number(data.interval);try{await api('/api/settings',data);form.elements.telegram_token.value='';form.elements.bark_key.value='';form.elements.clear_telegram_token.checked=false;form.elements.clear_bark_key.checked=false;settingsLoaded=false;$('#settings-dialog').close();settingsMenuDialog.close();await refresh();toast('设置已保存')}catch(e){toast(e.message)}});
for(const id of ['#filter-kind'])$(id).addEventListener('change',()=>{page=1;loadEvents().catch(e=>toast(e.message))});$('#prev').addEventListener('click',()=>{page--;loadEvents().catch(e=>toast(e.message))});$('#next').addEventListener('click',()=>{page++;loadEvents().catch(e=>toast(e.message))});
setInterval(()=>{if(!$('#dashboard').hidden)scheduleSnapshots()},1000);document.addEventListener('visibilitychange',()=>{if(!document.hidden&&!$('#dashboard').hidden)scheduleSnapshots()});(async()=>{try{await api('/api/state');$('#login').hidden=true;$('#dashboard').hidden=false;await refresh()}catch{$('#dashboard').hidden=true;$('#login').hidden=false}finally{if($('#dashboard').hidden&&$('#login').hidden)$('#login').hidden=false;const boot=$('#boot');if(boot)boot.remove();requestAnimationFrame(()=>document.documentElement.classList.remove('booting'))}})();setInterval(refresh,5000);

document.querySelectorAll('[data-test]').forEach(button=>button.addEventListener('click',async()=>{const form=$('#settings-form'),channel=button.dataset.test;const data={channel};for(const key of (channel==='telegram'?['telegram_token','telegram_chat']:['bark_url','bark_key']))data[key]=form.elements[key].value;button.disabled=true;try{await api('/api/test-notification',data);toast(channel==='bark'&&!state.settings.bark_enabled?'测试消息已发送；请启用 Bark 通知并保存设置':channel==='bark'&&(form.elements.bark_key.value||form.elements.bark_url.value!==state.settings.bark_url)?'测试消息已发送；请保存当前 Bark 配置以用于订单通知':'测试消息发送成功，请查看 '+(channel==='telegram'?'Telegram':'Bark'))}catch(e){toast(e.message)}finally{button.disabled=false}}));

$('#account-form').addEventListener('submit',async e=>{e.preventDefault();const f=e.target,id=f.dataset.accountId,payload={name:f.elements.name.value,api_key:f.elements.api_key.value,api_secret:f.elements.api_secret.value,position_margin_limit_pct:f.elements.position_margin_limit_pct.value};if(id)payload.account_id=Number(id);const portfolio=f.elements.lead_portfolio_id.value.trim();if(portfolio!==f.dataset.leadPortfolioId)payload.lead_portfolio_id=portfolio;try{await api('/api/futures-account',payload);if(id)snapshotCache.delete(id);f.reset();$('#account-dialog').close();await refresh();toast('账号已保存')}catch(e){toast(e.message)}});
function renderAccountConfig(id){
 const a=state.futures_accounts.find(x=>x.id===id);if(!a)return;
 const breaker=(state.risk_breakers||[]).find(x=>x.scope==='account:'+id);
 const reconAll=(state.position_reconciliation||[]).filter(x=>x.account_id===id);
 const countOf=status=>reconAll.filter(x=>x.status===status).length;
 const reconBlocks=[
  ['over','待处理超配',countOf('over')-reconAll.filter(x=>x.status==='over'&&x.acknowledged).length,'critical'],
  ['ack','已确认超配',reconAll.filter(x=>x.status==='over'&&x.acknowledged).length,'muted'],
  ['unattributed','未归属持仓',countOf('unattributed'),'warn'],
  ['match','一致',countOf('match'),'ok']
 ];
 const order={over:0,unattributed:1,match:2};
 const reconRows=[...reconAll].sort((a,b)=>(order[a.status]??3)-(order[b.status]??3)||String(a.symbol).localeCompare(String(b.symbol))||String(a.position_side).localeCompare(String(b.position_side)));
 const riskSection=breaker?`<section class="copy-config-section"><div class="copy-config-heading"><div><h3>风控暂停</h3><p>${esc(breaker.reason)}</p></div><button type="button" class="secondary" data-reset-breaker="account:${id}">解除暂停</button></div></section>`:'';
 const reconSection=reconAll.length?`<section class="copy-config-section"><div class="copy-config-heading"><div><h3>持仓对账</h3><p>本地归属 vs 交易所实际持仓</p></div><button type="button" class="secondary recon-toggle" data-recon-toggle="${id}">查看明细</button></div><div class="recon-summary">${reconBlocks.map(b=>`<div class="recon-summary-item ${b[3]}"><span class="recon-summary-label">${b[1]}</span><strong class="recon-summary-value">${b[2]}</strong></div>`).join('')}</div><div class="recon-detail" hidden><div class="recon-table"><div class="recon-row recon-head"><span>交易对 / 方向</span><span>状态</span><span>实际持仓</span><span>本地归属</span><span>差异</span></div>${reconRows.map(x=>{const state=x.status==='over'?(x.acknowledged?['超配 · 已确认','muted']:['超配 · 待处理','critical']):x.status==='unattributed'?['未归属','warn']:['一致','ok'];const diff=Number(x.difference);return `<div class="recon-row ${state[1]}"><span class="recon-pair"><strong>${esc(x.symbol)}</strong><em>${esc(x.position_side)}</em></span><span class="recon-badge ${state[1]}">${state[0]}</span><span class="recon-value" data-label="实际持仓">${esc(trimQuantity(x.actual_quantity))}</span><span class="recon-value" data-label="本地归属">${esc(trimQuantity(x.local_quantity))}</span><span class="recon-value recon-diff" data-label="差异">${diff>0?'+':''}${esc(trimQuantity(x.difference))}</span></div>`}).join('')}</div></div></section>`:'';
 $('#config-title').textContent=a.name;$('#config-subtitle').textContent=`单持仓保证金上限 ${a.position_margin_limit_pct==='0'?'关闭':a.position_margin_limit_pct+'%'} · 开仓按资金比例乘以倍数，平仓按持仓比例执行`;
 const recent=state.copy_tasks.filter(x=>x.account_id===id).slice(0,5);
 const leaders=state.targets.map(t=>{
  const binding=state.copy_bindings.find(b=>b.account_id===id&&b.target_id===t.id),bound=!!binding,live=state.copy_live.some(b=>b.account_id===id&&b.target_id===t.id&&b.enabled);
  return `<div class="config-line copy-leader ${bound?'is-bound':''}"><div class="copy-leader-top"><label class="config-name"><input type="checkbox" data-account="${id}" data-target="${esc(t.id)}" ${bound?'checked':''}><span><strong>${esc(t.name)}</strong><small>${t.enabled?'监听中':'监听已暂停'}</small></span></label>${bound?`<span class="copy-live-status ${live?'active':''}">${live?'跟单中':'未开启'}</span>`:''}</div>${bound?`<div class="copy-leader-controls"><label class="copy-multiplier">跟单倍数 <input type="number" min="0.0001" max="100" step="0.0001" required value="${esc(binding.multiplier)}" data-multiplier-input aria-label="${esc(t.name)}跟单倍数"><span>倍</span></label><button type="button" class="secondary" data-save-multiplier="${esc(t.id)}" data-multiplier-account="${id}">保存</button><div class="copy-toggle-control"><span class="copy-toggle-label">${live?'跟单已开启':'跟单已关闭'}</span><button type="button" class="switch ${live?'on':''}" role="switch" aria-checked="${!!live}" aria-label="${esc(t.name)}跟单开关" data-copy-account="${id}" data-copy-target="${esc(t.id)}" data-copy-active="${live?'1':'0'}"></button></div></div>`:''}</div>`
 }).join('');
 const history=recent.map(x=>`<div class="copy-recent-row"><div><strong>${esc(JSON.parse(x.body).symbol)}</strong><span>${esc(({pending:'待执行',submitted:'待确认',filled:'已成交',finished:'已结束',skipped:'已跳过',cancelled:'已取消'})[x.state]||x.state)}</span></div>${x.error?`<p class="error">${esc(x.error)}</p>`:''}${x.available_balance!==null&&x.available_balance!==undefined?`<p>下单前钱包 ${formatMoney(x.wallet_balance)} ${esc(x.asset)} · 可用 ${formatMoney(x.available_balance)}<br>带单余额 ${formatMoney(x.lead_balance)} · 数量 ${esc(x.planned_quantity)}</p>`:''}</div>`).join('');
 $('#config-content').innerHTML=`${riskSection}${reconSection}<section class="copy-config-section"><div class="copy-config-heading"><div><h3>带单员设置</h3><p>勾选关联对象，设置倍数并开启跟单</p></div><span>${state.copy_bindings.filter(b=>b.account_id===id).length} 位已关联</span></div><div class="copy-leader-list">${leaders||'<p class="muted">请先添加带单员。</p>'}</div></section>${recent.length?`<details class="copy-recent"><summary>最近跟单 <span>${recent.length} 条</span></summary><div class="copy-recent-list">${history}</div></details>`:''}<div class="copy-account-actions"><button type="button" class="secondary" data-edit-account="${id}">编辑账户</button><button type="button" class="quiet copy-delete" data-delete-account="${id}">删除账户</button></div>`;
}
$('#account-list').addEventListener('error',e=>{if(e.target.matches('.account-symbol img'))e.target.remove()},true);
$('#account-list').addEventListener('click',async e=>{const row=e.target.closest('[data-select-account]');if(row&&!e.target.closest('[data-account-records],[data-bindings],.account-lead-label')){selectedAccountId=Number(row.dataset.selectAccount);inlineCopyPage=1;inlineCopyRequest++;$('#inline-copy-body').innerHTML='<tr><td colspan="8" class="muted">加载中…</td></tr>';loadInlineCopyRecords();const list=$('#account-list'),left=row.getBoundingClientRect().left-list.getBoundingClientRect().left,right=row.getBoundingClientRect().right-list.getBoundingClientRect().right;if(left<0||right>0)list.scrollBy({left:left<0?left:right,behavior:'smooth'});renderSelectedAccount();refresh();return}const records=e.target.closest('[data-account-records]');if(records){const a=state.futures_accounts.find(x=>x.id===Number(records.dataset.accountRecords));if(a){selectedAccountId=a.id;inlineCopyPage=1;inlineCopyRequest++;$('#inline-copy-body').innerHTML='<tr><td colspan="8" class="muted">加载中…</td></tr>';renderSelectedAccount();$('#inline-copy-disclosure').open=true;loadInlineCopyRecords();refresh();$('#inline-copy-section').scrollIntoView({behavior:'smooth',block:'start'})}return}const cfg=e.target.closest('[data-bindings]');if(cfg){renderAccountConfig(Number(cfg.dataset.bindings));$('#config-dialog').showModal();return}});
$('#test-futures-network').addEventListener('click',async e=>{const button=e.currentTarget,status=$('#futures-network-status');button.disabled=true;status.textContent='正在测试…';try{const data=await api('/api/futures-network');status.textContent=(data.ok?'合约网络探针可访问':'合约网络探针不可访问：'+data.error)+' · '+(data.proxy_enabled?'已配置代理':'未使用代理');status.className='setting-state '+(data.ok?'positive':'error')}catch(error){status.textContent='测试失败：'+error.message;status.className='setting-state error'}finally{button.disabled=false}});
function openAccountForm(account=null){const f=$('#account-form');f.reset();f.dataset.accountId=account?String(account.id):'';f.elements.name.value=account?account.name:'';f.elements.position_margin_limit_pct.value=account?.position_margin_limit_pct??'0';f.dataset.leadPortfolioId=account?.lead_portfolio_id||'';f.elements.lead_portfolio_id.value=f.dataset.leadPortfolioId;for(const field of ['api_key','api_secret']){f.elements[field].required=!account;f.elements[field].placeholder=account?'留空保留已有密钥':''}$('#account-form-title').textContent=account?'编辑合约 API 账号':'添加合约 API 账号';$('#account-dialog').showModal()}
$('#open-account').addEventListener('click',()=>openAccountForm());
$('#close-account').addEventListener('click',()=>$('#account-dialog').close());
$('#close-records').addEventListener('click',()=>{recordsRequest++;recordScope=null;$('#records-dialog').close()});
$('#records-dialog').addEventListener('close',()=>{recordsRequest++;recordScope=null});
$('#close-config').addEventListener('click',()=>$('#config-dialog').close());

function selectChannel(channel){document.querySelectorAll('[data-channel]').forEach(section=>section.hidden=section.dataset.channel!==channel);document.querySelectorAll('[data-channel-tab]').forEach(tab=>tab.classList.toggle('active',tab.dataset.channelTab===channel))}
document.querySelectorAll('[data-open-settings]').forEach(button=>button.addEventListener('click',()=>{const group=button.dataset.openSettings;document.querySelectorAll('[data-settings-group]').forEach(section=>section.hidden=section.dataset.settingsGroup!==group);$('#notification-tabs').hidden=group!=='notifications';$('#settings-dialog').classList.toggle('notification-dialog',group==='notifications');if(group==='notifications'){selectChannel('telegram');$('#telegram-state').textContent=state.settings.telegram_enabled?'已启用':'未启用';$('#bark-state').textContent=state.settings.bark_enabled?'已启用':'未启用'}$('#settings-dialog-title').textContent=group==='monitor'?'监听参数':'通知配置';$('#settings-dialog').showModal()}));
document.querySelectorAll('[data-channel-tab]').forEach(tab=>tab.addEventListener('click',()=>selectChannel(tab.dataset.channelTab)));
function resetSettingsForm(){const f=$('#settings-form');f.elements.telegram_token.value='';f.elements.bark_key.value='';f.elements.clear_telegram_token.checked=false;f.elements.clear_bark_key.checked=false;fillSettings(state.settings)}
function closeSettings(){resetSettingsForm();$('#settings-dialog').close()}
$('#close-settings').addEventListener('click',closeSettings);
$('#cancel-settings').addEventListener('click',closeSettings);
$('#settings-dialog').addEventListener('cancel',resetSettingsForm);

$('#refresh-positions').addEventListener('click',async()=>{if(selectedAccountId===null)return;const id=selectedAccountId,button=$('#refresh-positions');button.disabled=true;try{await loadAccountSnapshot(id,true)}catch(e){}finally{button.disabled=false;await refresh()}});

function estimatedLeaderReturns(position,mark){const q=decimalParts(position.quantity),entry=decimalParts(position.avg_price),price=decimalParts(mark);if(position.uncertain||!q||!entry||!price||q.n<=0n||entry.n<=0n||price.n<=0n||!['LONG','SHORT'].includes(position.side))return null;const diff=price.n*entry.d-entry.n*price.d, sign=position.side==='LONG'?1n:-1n, numerator=diff*q.n*sign*10000n,denominator=price.d*entry.d*q.d,negative=numerator<0n,absolute=negative?-numerator:numerator;let units=absolute/denominator;if((absolute%denominator)*2n>=denominator)units++;const pnl=(negative&&units>0n?'-':'')+String(units/10000n)+'.'+String(units%10000n).padStart(4,'0');return {pnl,ratio:formatRatio(diff*sign,entry.n*price.d),pnlClass:negative?'negative':'positive'}}

function switchWorkspaceTab(tab){
 workspaceTab=tab;document.querySelectorAll('[data-workspace-tab]').forEach(button=>{const active=button.dataset.workspaceTab===tab;button.classList.toggle('active',active);button.setAttribute('aria-selected',String(active))});
 $('#workspace-accounts').hidden=tab!=='accounts';$('#inline-copy-section').hidden=tab!=='accounts';$('#workspace-leaders').hidden=tab!=='leaders';leaderDetailRequest++;inlineCopyRequest++;if(tab==='leaders')loadSelectedLeader();else loadInlineCopyRecords();
}
document.querySelectorAll('[data-workspace-tab]').forEach(button=>button.addEventListener('click',()=>switchWorkspaceTab(button.dataset.workspaceTab)));
function resetLeaderDetail(){leaderDetailRequest++;$('#selected-leader-positions-body').innerHTML='<tr><td colspan="7" class="muted">加载中…</td></tr>';$('#selected-leader-orders-body').innerHTML='<tr><td colspan="7" class="muted">加载中…</td></tr>';$('#selected-leader-status').textContent='';}
document.querySelectorAll('[data-leader-detail]').forEach(button=>button.addEventListener('click',()=>{leaderDetailTab=button.dataset.leaderDetail;selectedLeaderPage=1;document.querySelectorAll('[data-leader-detail]').forEach(b=>{const active=b===button;b.classList.toggle('active',active);b.setAttribute('aria-selected',String(active))});$('#selected-leader-positions').hidden=leaderDetailTab!=='positions';$('#selected-leader-orders').hidden=leaderDetailTab!=='orders';resetLeaderDetail();loadSelectedLeader()}));
let leaderDetailPending=null;
async function loadSelectedLeader(){
 const target=state?.targets.find(t=>String(t.id)===selectedLeaderId);$('#selected-leader-refresh').disabled=!target;$('#selected-leader-title').textContent=target?target.name+' · 带单详情':'带单员详情';$('#selected-leader-subtitle').textContent=target?'持仓为历史重放估算 · 订单为已保存记录':'选择带单员查看持仓与订单';
 if(!target){leaderDetailRequest++;$('#selected-leader-status').textContent='暂无带单员';$('#selected-leader-positions-body').innerHTML='<tr><td colspan="7" class="muted">暂无可重放持仓</td></tr>';$('#selected-leader-orders-body').innerHTML='<tr><td colspan="7" class="muted">暂无订单记录</td></tr>';$('#selected-leader-page-info').textContent='';$('#selected-leader-prev').disabled=true;$('#selected-leader-next').disabled=true;return}
 const id=selectedLeaderId,tab=leaderDetailTab,currentPage=selectedLeaderPage,action=$('#selected-leader-order-action').value,key=[id,tab,currentPage,action].join(':');if(leaderDetailPending?.key===key&&leaderDetailPending.request===leaderDetailRequest)return;const request=++leaderDetailRequest;leaderDetailPending={key,request};const valid=()=>request===leaderDetailRequest&&workspaceTab==='leaders'&&selectedLeaderId===id&&leaderDetailTab===tab&&selectedLeaderPage===currentPage;
 try{
  if(tab==='positions'){
   const d=await api('/api/leader-positions?target='+encodeURIComponent(id));if(!valid())return;
   let prices={};if(d.positions.length){try{const quotes=await api('/api/leader-mark-prices');prices=quotes.prices||{}}catch{}}if(!valid())return;
   const sync=d.sync,missingPrice=d.positions.some(p=>!prices[p.symbol]);let message=d.monitor.error?'实时采集异常：'+d.monitor.error:!d.monitor.enabled?'实时监听已暂停':sync?.complete?'历史同步完成 · 已保存 '+d.count+' 条成交':sync?.error?'历史同步暂停：'+sync.error:d.history_active?'历史正在同步 · 已保存 '+d.staged+' 条成交':'历史未完成 · 已保存 '+d.count+' 条成交';if(missingPrice)message+=' · 部分标记价格暂不可用';
   const rows=d.positions.length?d.positions.map(p=>{const mark=prices[p.symbol],returns=estimatedLeaderReturns(p,mark),pnlClass=returns?.pnlClass||'',unit=p.symbol.endsWith('USDT')?'USDT':p.symbol.endsWith('USDC')?'USDC':'';return `<tr><td><strong>${esc(p.symbol)}</strong></td><td><span class="tag ${p.side==='LONG'?'long':'short'}">${p.side==='LONG'?'多':'空'}</span></td><td>${p.quantity==null?'未知':esc(p.quantity)}</td><td>${p.avg_price==null?'未知':formatPrice(p.avg_price)}</td><td>${mark?formatPrice(mark):'—'}</td><td class="${pnlClass}">${returns?formatMoney(returns.pnl)+(unit?' '+unit:''):'—'}</td><td class="${pnlClass}">${returns?.ratio??'—'}</td></tr>`}).join(''):'<tr><td colspan="7" class="muted">暂无可重放持仓</td></tr>';
   $('#selected-leader-positions-body').innerHTML=rows;$('#selected-leader-status').textContent=message;
  }else{
   const params=new URLSearchParams({page:currentPage,target:id,kind:'order',limit:10,action}),d=await api('/api/events?'+params);if(!valid())return;$('#selected-leader-status').textContent='展示该带单员已保存的交易记录';$('#selected-leader-orders-body').innerHTML=d.list.length?d.list.map(eventRow).join(''):'<tr><td colspan="7" class="muted">暂无订单记录</td></tr>';$('#selected-leader-page-info').textContent=`共 ${d.total} 条 · 第 ${currentPage} / ${Math.max(1,Math.ceil(d.total/10))} 页`;$('#selected-leader-prev').disabled=currentPage<=1;$('#selected-leader-next').disabled=currentPage*10>=d.total;
  }
 }catch(e){if(valid())$('#selected-leader-status').textContent='查询失败：'+e.message}finally{if(leaderDetailPending?.request===request)leaderDetailPending=null}
}
$('#selected-leader-order-action').addEventListener('change',()=>{selectedLeaderPage=1;resetLeaderDetail();loadSelectedLeader()});
$('#selected-leader-prev').addEventListener('click',()=>{if(selectedLeaderPage>1){selectedLeaderPage--;resetLeaderDetail();loadSelectedLeader()}});
$('#selected-leader-next').addEventListener('click',()=>{selectedLeaderPage++;resetLeaderDetail();loadSelectedLeader()});
$('#selected-leader-refresh').addEventListener('click',async e=>{if(!selectedLeaderId)return;const button=e.currentTarget,id=selectedLeaderId;button.disabled=true;try{await api('/api/leader-history-refresh',{target:id});toast('已开始更新交易历史');if(id===selectedLeaderId){resetLeaderDetail();loadSelectedLeader()}}catch(error){toast(error.message)}finally{button.disabled=!selectedLeaderId}});

let inlineCopyPage=1,inlineCopyRequest=0,inlineCopyPending=null;
async function loadInlineCopyRecords(){
 const account=state?.futures_accounts.find(a=>a.id===selectedAccountId);$('#inline-copy-title').textContent=account?account.name+' · 跟单记录':'跟单记录';
 if(!$('#inline-copy-disclosure').open)return;
 if(!account){inlineCopyRequest++;$('#inline-copy-body').innerHTML='<tr><td colspan="8" class="muted">选择账户查看跟单记录</td></tr>';$('#inline-copy-page-info').textContent='';$('#inline-copy-prev').disabled=true;$('#inline-copy-next').disabled=true;return}
 const accountId=account.id,currentPage=inlineCopyPage,key=accountId+':'+currentPage;if(inlineCopyPending?.key===key&&inlineCopyPending.request===inlineCopyRequest)return;const request=++inlineCopyRequest;inlineCopyPending={key,request};const valid=()=>request===inlineCopyRequest&&workspaceTab==='accounts'&&$('#inline-copy-disclosure').open&&selectedAccountId===accountId&&inlineCopyPage===currentPage;
 try{const data=await api('/api/copy-tasks?'+new URLSearchParams({account_id:accountId,page:currentPage,limit:10}));if(!valid())return;$('#inline-copy-body').innerHTML=data.list.length?data.list.map(copyTaskRow).join(''):'<tr><td colspan="8" class="muted">暂无跟单记录</td></tr>';$('#inline-copy-page-info').textContent=`共 ${data.total} 条 · 第 ${currentPage} / ${Math.max(1,Math.ceil(data.total/10))} 页`;$('#inline-copy-prev').disabled=currentPage<=1;$('#inline-copy-next').disabled=currentPage*10>=data.total;
  for(const row of data.list){if(!valid())return;if(!['close','unmatched_close'].includes(row.action)||!['filled','finished'].includes(row.state)||!(Number(row.result?.executedQty)>0))continue;const cell=$('#inline-copy-body').querySelector(`[data-copy-pnl="${CSS.escape(String(row.id))}"]`);if(!cell)continue;try{const cacheKey=String(accountId)+':'+row.id;let pending=copyPnlCache.get(cacheKey);if(!pending){pending=api('/api/copy-task-pnl?'+new URLSearchParams({account_id:accountId,task_id:row.id}));copyPnlCache.set(cacheKey,pending);pending.catch(()=>copyPnlCache.delete(cacheKey))}const pnl=await pending;if(!valid())return;cell.textContent=pnl.pnl===null?'—':formatMoney(pnl.pnl)+' '+pnl.asset;if(pnl.pnl!==null)cell.classList.add(Number(pnl.pnl)<0?'negative':'positive')}catch{if(valid())cell.textContent='查询失败'}}
 }catch(e){if(valid())$('#inline-copy-body').innerHTML=`<tr><td colspan="8" class="error">查询失败：${esc(e.message)}</td></tr>`}finally{if(inlineCopyPending?.request===request)inlineCopyPending=null}
}
$('#inline-copy-prev').addEventListener('click',()=>{if(inlineCopyPage>1){inlineCopyPage--;inlineCopyRequest++;loadInlineCopyRecords()}});
$('#inline-copy-next').addEventListener('click',()=>{inlineCopyPage++;inlineCopyRequest++;loadInlineCopyRecords()});

$('#inline-copy-disclosure').addEventListener('toggle',()=>{inlineCopyRequest++;if($('#inline-copy-disclosure').open&&workspaceTab==='accounts')loadInlineCopyRecords()});

function positionAttributionData(symbol,side,amount){
 if(!Array.isArray(state.copied_positions))return {error:'跟单归属暂不可用'};
 const candidates=state.copied_positions.filter(x=>x.account_id===selectedAccountId&&x.symbol===symbol&&x.position_side===side);
 if(candidates.some(x=>!decimalParts(x.quantity)))return {error:'跟单记录异常，请核对'};
 const rows=candidates.filter(x=>decimalParts(x.quantity).n!==0n);
 let actual=decimalParts(amount);if(!actual)return {error:'持仓数量不可用'};
 actual.n=actual.n<0n?-actual.n:actual.n;let n=actual.n,d=actual.d;
 for(const x of rows){const q=decimalParts(x.quantity);if(!q||q.n<0n)return {error:'跟单记录异常，请核对'};const scale=d>q.d?d:q.d;n=n*(scale/d)-q.n*(scale/q.d);d=scale}
 const digits=String(n<0n?-n:n).padStart(String(d).length,'0'),places=String(d).length-1;
 return {rows,unmatched:n<0n?null:(places?digits.slice(0,-places)+'.'+digits.slice(-places):digits),mismatch:n<0n};
}
function renderPositionAttribution(symbol,side,amount){
 const data=positionAttributionData(symbol,side,amount);
 if(data.error)return `<span class="position-ownership error">${esc(data.error)}</span>`;
 const rows=data.rows.map(x=>`<span><span>${esc(x.target_name)}</span><b>${esc(trimQuantity(x.quantity))}</b></span>`).join('');
 const extra=data.mismatch?'<span class="error">跟单数量超过实际持仓，请核对</span>':(nonzeroDecimal(data.unmatched)?`<span><span title="可能包含历史缺失的跟单">未关联仓位</span><b>${esc(trimQuantity(data.unmatched))}</b></span>`:'');
 return `<span class="position-ownership" aria-label="持仓归属"><span class="position-ownership-title">当前跟单持仓</span>${rows||(!extra?'<span>暂无跟单记录</span>':'')}${extra}</span>`;
}

let attributionActive=null;
function trimQuantity(value){if(value===null||value===undefined)return '—';const text=String(value).trim();if(!/^[-+]?\d+(?:\.\d+)?$/.test(text))return text;let result=text;if(text.includes('.')){result=text.replace(/0+$/,'').replace(/\.$/,'')}return result==='-0'?'0':result}
function positionQuantityTrigger(symbol,side,amount){
 const data=positionAttributionData(symbol,side,amount),warning=data.mismatch||!!data.error;
 const shown=trimQuantity(amount);return `<button type="button" class="position-quantity-trigger${warning?' has-warning':''}" data-position-symbol="${esc(symbol)}" data-position-side="${esc(side)}" data-position-amount="${esc(amount)}" aria-label="${esc(symbol)} 持仓 ${esc(shown)}，查看跟单归属${warning?'，数量异常':''}" aria-describedby="position-tooltip">${esc(shown)}<span class="quantity-info" aria-hidden="true">${warning?'!':'ⓘ'}</span></button>`;
}
function hideAttributionTooltip(){attributionActive=null;$('#position-tooltip').hidden=true}
function showAttributionTooltip(button){
 const tooltip=$('#position-tooltip');attributionActive={account:selectedAccountId,symbol:button.dataset.positionSymbol,side:button.dataset.positionSide};
 tooltip.innerHTML=renderPositionAttribution(button.dataset.positionSymbol,button.dataset.positionSide,button.dataset.positionAmount);tooltip.hidden=false;
 const rect=button.getBoundingClientRect(),width=tooltip.offsetWidth,height=tooltip.offsetHeight;
 tooltip.style.left=Math.max(8,Math.min(rect.left,window.innerWidth-width-8))+'px';
 tooltip.style.top=Math.max(8,rect.bottom+8+height>window.innerHeight?rect.top-height-8:rect.bottom+8)+'px';
}
function refreshAttributionTooltip(){
 if(!attributionActive)return;
 if(attributionActive.account!==selectedAccountId){hideAttributionTooltip();return}
 const button=Array.from(document.querySelectorAll('[data-position-symbol]')).find(el=>el.dataset.positionSymbol===attributionActive.symbol&&el.dataset.positionSide===attributionActive.side);
 if(button)showAttributionTooltip(button);else hideAttributionTooltip();
}
const positionBody=$('#positions-body');
positionBody.addEventListener('pointerover',e=>{const button=e.target.closest('[data-position-symbol]');if(button&&e.pointerType!=='touch')showAttributionTooltip(button)});
positionBody.addEventListener('pointerout',e=>{const button=e.target.closest('[data-position-symbol]');if(button&&!button.contains(e.relatedTarget)&&e.pointerType!=='touch')hideAttributionTooltip()});
positionBody.addEventListener('focusin',e=>{const button=e.target.closest('[data-position-symbol]');if(button)showAttributionTooltip(button)});
positionBody.addEventListener('focusout',e=>{if(e.target.closest('[data-position-symbol]'))hideAttributionTooltip()});
positionBody.addEventListener('click',e=>{const button=e.target.closest('[data-position-symbol]');if(button)showAttributionTooltip(button)});
document.addEventListener('pointerdown',e=>{if(!e.target.closest('[data-position-symbol]'))hideAttributionTooltip()});
window.addEventListener('resize',refreshAttributionTooltip);
document.addEventListener('click',async e=>{const b=e.target.closest('[data-resolve-copy]');if(!b)return;e.preventDefault();e.stopPropagation();const id=Number(b.dataset.resolveCopy);if(!confirm('会先向交易所查询原订单；只有确认订单不存在时才会结束该任务，不会重发。继续？'))return;b.disabled=true;try{const data=await api('/api/resolve-copy-task',{id});toast(data.result==='settled'?'交易所订单已确认，按成交结果结算':'交易所无此订单，任务已结束');await refresh()}catch(err){toast(err.message)}finally{b.disabled=false}});
document.addEventListener('click',async e=>{const b=e.target.closest('[data-reset-breaker]');if(!b)return;e.preventDefault();e.stopPropagation();const scope=b.dataset.resetBreaker;if(!confirm('确认已核对持仓和 API Key，解除该风控暂停？解除后不会自动开启跟单；当前对账差异会记录为已人工确认，之后同一差异不会再自动暂停跟单。'))return;b.disabled=true;try{await api('/api/risk-breaker',{scope,action:'reset'});toast('风控暂停已解除，请核对后自行开启跟单');await refresh()}catch(err){toast(err.message)}finally{b.disabled=false}});

document.addEventListener('click',e=>{const button=e.target.closest('[data-recon-toggle]');if(!button)return;e.preventDefault();e.stopPropagation();const detail=button.closest('.copy-config-section').querySelector('.recon-detail');if(!detail)return;detail.hidden=!detail.hidden;button.setAttribute('aria-expanded',String(!detail.hidden));button.textContent=detail.hidden?'查看明细':'收起明细'});

const ratioHelpBubble=document.createElement('div');
ratioHelpBubble.id='ratio-help-bubble';
ratioHelpBubble.role='tooltip';
ratioHelpBubble.hidden=true;
let ratioHelpTarget=null;
function hideRatioHelp(){
 ratioHelpTarget?.removeAttribute('aria-describedby');
 ratioHelpTarget=null;
 ratioHelpBubble.hidden=true;
}
function showRatioHelp(control){
 if(!control||ratioHelpTarget===control)return;
 hideRatioHelp();
 ratioHelpTarget=control;
 (control.closest('dialog')||document.body).append(ratioHelpBubble);
 ratioHelpBubble.textContent=control.dataset.ratioHelp;
 ratioHelpBubble.hidden=false;
 control.setAttribute('aria-describedby',ratioHelpBubble.id);
 const rect=control.getBoundingClientRect();
 const width=ratioHelpBubble.offsetWidth,height=ratioHelpBubble.offsetHeight;
 ratioHelpBubble.style.left=Math.max(8,Math.min(rect.left,document.documentElement.clientWidth-width-8))+'px';
 ratioHelpBubble.style.top=(rect.bottom+height+14<=window.innerHeight?rect.bottom+6:Math.max(8,rect.top-height-6))+'px';
}
document.addEventListener('pointerover',e=>{if(e.pointerType==='mouse')showRatioHelp(e.target.closest('[data-ratio-help]'))});
document.addEventListener('pointerout',e=>{if(e.pointerType==='mouse'&&ratioHelpTarget?.contains(e.target)&&!ratioHelpTarget.contains(e.relatedTarget)&&ratioHelpTarget!==document.activeElement)hideRatioHelp()});
document.addEventListener('focusin',e=>showRatioHelp(e.target.closest('[data-ratio-help]')));
document.addEventListener('focusout',e=>{if(ratioHelpTarget===e.target)hideRatioHelp()});
document.addEventListener('click',e=>{const control=e.target.closest('[data-ratio-help]');if(control)showRatioHelp(control);else hideRatioHelp()});
document.addEventListener('keydown',e=>{if(e.key==='Escape')hideRatioHelp()});
window.addEventListener('scroll',hideRatioHelp,{capture:true,passive:true});
window.addEventListener('resize',hideRatioHelp);
