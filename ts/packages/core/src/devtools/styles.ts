export const panelStyles: string = `
:host{display:block;color-scheme:dark;container-type:inline-size}
*{box-sizing:border-box}
section{--line:#2a3443;--text:#eef4ff;--dim:#a2b0c3;--mint:#62e5bd;--mono:ui-monospace,SFMono-Regular,Consolas,monospace;
  background:#111823;color:var(--text);font:13px/1.45 system-ui,sans-serif;border:1px solid var(--line);border-radius:14px;overflow:hidden}
header,.bar,.controls,.row,.title{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
header,.bar{padding:12px 16px;border-bottom:1px solid var(--line);justify-content:space-between}
.title{font-weight:620;font-size:14px}
header .title{font-size:16px;letter-spacing:-.3px}
.logo{font:700 18px var(--mono);color:var(--mint)}
.live,.count,small,dt,.time,.detail{color:var(--dim);font:12px/1.5 var(--mono)}
.live{color:var(--mint);text-transform:uppercase;letter-spacing:1px;font-size:11px}
.live.paused{color:#ffd28a}
.live:before,.tag:before{content:'';display:inline-block;vertical-align:2px;width:6px;height:6px;background:currentColor;border-radius:50%;margin-right:6px}
button,select,input{background:#1b2533;color:inherit;border:1px solid #394659;border-radius:6px;padding:6px 10px;font:inherit}
button,select{cursor:pointer}
input.search{width:150px;padding:5px 8px;font-size:12px}
button:hover,select:hover{background:#263346}
button:focus-visible,select:focus-visible,input:focus-visible,.viewport:focus-visible{outline:2px solid #fff;outline-offset:-3px}
button:disabled{opacity:.55;cursor:default}
button[aria-pressed=true]{border-color:var(--mint);background:#173632;color:var(--mint)}
.workspace{display:grid;grid-template-columns:minmax(0,1fr) 230px;border-bottom:1px solid var(--line)}
.viewport{overflow:auto;max-height:340px;min-height:200px;display:grid;align-items:safe center;justify-content:safe center;
  background:radial-gradient(#263245 .9px, transparent 1px) 0 0 / 16px 16px,#0b111b}
.canvas{position:relative}
svg{position:absolute;inset:0;pointer-events:none;fill:none;stroke:#516079;stroke-width:1.5}
path.active{stroke:var(--mint);stroke-width:2}
.atom,.write,.storeWrite{--accent:var(--mint)}
.computed,.compute{--accent:#b69bff}
.effect,.flush{--accent:#ffc678}
.subscription,.optimisticLayer{--accent:#80bfff}
.error{--accent:#ff8c99}
.node{position:absolute;display:grid;align-content:center;gap:2px;text-align:left;background:#171f2d;padding:6px 11px;border-radius:9px}
.node.dimmed{opacity:.28}
.struct{margin-top:12px;border-top:1px solid var(--line);padding-top:8px}
.struct summary{cursor:pointer;color:var(--dim);font:12px/1.5 var(--mono)}
.struct pre{margin:6px 0 0;padding:8px;background:#0b111b;border:1px solid var(--line);border-radius:6px;font:11px/1.45 var(--mono);overflow:auto;max-height:140px}
.editor{display:flex;gap:6px;margin-top:12px;border-top:1px solid var(--line);padding-top:10px}
.editor input{flex:1;min-width:0;font:12px/1.4 var(--mono);padding:5px 8px}
.node b,.subject,.detail{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.node b{color:var(--text);font-weight:600}
.node small{display:flex;justify-content:space-between;font-size:11px}
.tag{color:var(--accent);font:12px/1.5 var(--mono)}
aside{padding:16px;border-left:1px solid var(--line);overflow:auto;max-height:340px;overflow-wrap:anywhere}
h3{font-size:15px;margin:6px 0 12px}
dl{display:grid;grid-template-columns:auto minmax(0,1fr);gap:6px 12px;margin:0}
dd{font:12px/1.5 var(--mono);text-align:right;margin:0;white-space:pre-wrap}
.chart{padding:10px 16px;border-bottom:1px solid var(--line);background:#0d141f}
.activity{display:flex;height:40px;gap:3px}
.bin{display:flex;flex-direction:column-reverse;flex:1;border:0;border-radius:3px;background:#182130;padding:0;overflow:hidden;min-width:0}
.bin:disabled{opacity:1}
.bin span{width:100%;background:var(--accent);min-height:3px}
.bin[aria-pressed=true]{outline:2px solid white}
.axis{display:flex;justify-content:space-between;color:var(--dim);font:11px var(--mono);margin-top:6px}
.list{overflow:auto;max-height:260px}
.row{width:100%;display:grid;grid-template-columns:102px 82px minmax(90px,1fr) minmax(100px,1.3fr);padding:9px 16px;border:0;border-bottom:1px solid #202a39;border-radius:0;background:none;text-align:left}
.row .tag{text-transform:capitalize}
.row.linked{background:#152a30}
.row .detail{text-align:right}
.empty{color:var(--dim);margin:24px;text-align:center}
@container (max-width:680px){
.workspace{grid-template-columns:minmax(0,1fr)}
aside{border:0;border-top:1px solid var(--line);max-height:300px}
.row{grid-template-columns:94px 76px minmax(0,1fr);gap:4px}
.row .detail{grid-column:1/-1;text-align:left;white-space:normal;overflow-wrap:anywhere}
header,.bar,.row{padding:10px}
}
`;
