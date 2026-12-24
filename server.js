/* 加贝英语台 · 后端代理
 * 职责：
 *   POST /ocr  —— 照片 → 视觉模型 → [{en,phonetic,pos,zh,ex}]（无 key 时回退本地 Tesseract）
 *   POST /asr  —— 录音 → 通义 Paraformer → {text}
 *   GET  /     —— 自检页（显示 key/服务商/接口状态）
 * 关键：API Key 只存在本服务端（.env），绝不进前端，避免泄露。
 */
require('dotenv').config();
// 把任何未捕获的崩溃打到 Render 日志，避免“静默 502”
process.on('unhandledRejection', e => console.error('[CRASH] UNHANDLED_REJECTION:', e && e.stack || e));
process.on('uncaughtException', e => console.error('[CRASH] UNCAUGHT_EXCEPTION:', e && e.stack || e));
const express = require('express');
const cors = require('cors');
const multer = require('multer');
const path = require('path');
const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const os = require('os');
// 实时语音识别依赖 ws；若未安装，主服务仍正常启动，仅 /asr-realtime 不可用（避免整个进程崩溃导致部署失败）
let WebSocketServer = null, WebSocket = null, WS_AVAILABLE = false;
try {
  ({ WebSocketServer, WebSocket } = require('ws'));
  WS_AVAILABLE = true;
} catch (e) {
  console.warn('[WARN] 未检测到 ws 模块，实时语音识别(/asr-realtime)已禁用。如需“边说边出字”，请执行 `npm install ws` 后重新部署。OCR/ASR/TTS 不受影响。');
}

const app = express();
app.use(cors());
app.use(express.json({ limit: '20mb' }));
const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 20 * 1024 * 1024 } });

const PORT = process.env.PORT || 3000;
const VISION_PROVIDER = (process.env.VISION_PROVIDER || 'qwen').toLowerCase();
const ASR_PROVIDER = (process.env.ASR_PROVIDER || 'qwen').toLowerCase();
const API_KEY = (process.env.API_KEY || process.env.DASHSCOPE_API_KEY || '').trim();
const VISION_MODEL = process.env.VISION_MODEL || 'qwen3-vl-plus';
const ASR_MODEL = process.env.ASR_MODEL || 'paraformer-v2';
const ARK_ENDPOINT = process.env.ARK_ENDPOINT || '';
// 实时语音识别（paraformer-realtime-v2）业务空间专属域名；WorkspaceId 由用户开通实时服务后提供
const RT_WORKSPACE = (process.env.DASHSCOPE_WORKSPACE || 'ws-8tkk6xjf5kj0refl').trim();
// 实时识别 WebSocket 地址：默认用业务空间专属域名；若需改用百炼标准地址（非 workspace），
// 可在 Render 设 DASHSCOPE_RT_URL=wss://dashscope.aliyuncs.com/api-ws/v1/inference/ 覆盖。
const RT_WS_URL = (process.env.DASHSCOPE_RT_URL || ('wss://' + RT_WORKSPACE + '.cn-beijing.maas.aliyuncs.com/api-ws/v1/inference')).trim();

const OCR_PROMPT = `你是一个英语单词卡片识别器。图片里是单词学习卡片，每行形如「单词 /音标/ 词性. 中文意思」（音标和词性可能缺失）。
请识别并返回 JSON 数组，每个元素包含字段：en(英文单词)、phonetic(国际音标，不要斜杠，如 nekst)、pos(词性缩写如 n./v./adj./adv.)、zh(中文意思)、ex(英文例句，没有就填空字符串)。
只返回 JSON 数组本身，不要任何解释、不要 markdown 代码块标记。`;

// 短文拍照识图提示词：识别英文短文 + 对应中文翻译，按原文段落/分栏顺序组织为 paragraphs
// 覆盖规整版式与真实读物跨页版式（英文正文 + 独立译文框 + 词表/注释栏/插图/其它板块）
const PASSAGE_OCR_PROMPT = `你是一个英语短文识别器。输入是 1 到多张图片，为同一篇英语短文（可能跨页或分多张拍摄），可能带中文翻译。图片可能倾斜、旋转，请先按文字正向阅读，再按图片顺序（第 1 张、第 2 张、第 3 张……）处理。

第一步｜只提取「英文正文」，剔除非正文内容
常见版式包括：
(a) 英文句子与中文翻译逐行交替（一句英文，紧接着一句中文）；
(b) 左右双栏（左栏英文，右栏中文）；
(c) 先整段英文、再整段中文；
(d) 真实读物/课本跨页：英文正文排在一侧，中文译文集中在独立的「译文」框里，周围还有「单词加油站」词表、音标、括号逐词注释、栏目名、插图和相邻的另一篇内容。
必须忽略：书名/栏目名、章节标题、页码、单词表、音标、括号里的逐词释义（如 little、girl、wear 这类夹在中文里的括注）、插图文字、以及不属于本篇短文的其它板块（如相邻的另一篇故事）。title 只取本篇短文的标题，没有就留空。

第二步｜先逐句列出英文，再逐行抄录英文正文并标出「首行缩进」
- sentences：把英文正文按阅读顺序逐句列进 sentences：一句英文就是一个完整句（以句号、问号、感叹号结束；引号内有多句时，整个引号内容算一个句子，不要拆断引号）。不要把相邻多句合并，也不要把一句拆成两句。逐字忠实原图，严禁改写、替换或省略任何词：人名、反复出现的专有名词（如 Little Red Riding Hood）、引号内的话、动词时态都必须照抄，不可用 she、he 等代词替代。
- lines：把英文正文按图片上的**印刷行**逐行抄录，一行一条，按阅读顺序（先左页再右页，从上到下）。保留原图真实换行位置：不要把相邻两行合并成一条，也不要按句子重新断行；每行文字逐字照抄（行首行尾的标点、引号照原样）。
- indent：每条 line 标注该行行首是否有「首行缩进」——即该行第一个字母比同一栏的其余正文行**明显靠右**（约 1–2 个英文单词宽，肉眼可见整行右移）。每段的第一行、以及整篇第一行为 true；正文中间的自动折行、引号内换行、插图旁换行、跨页续行一律为 false。判断只看行首左边界，与句子长短、语义、行末留白无关；**行首是句子开头或首字母大写（如 When、Little、The）并不等于缩进，只要该行首字母与上下行左对齐就必须标 false**。
- 段落边界由后端按「indent 为 true 的行开头的句子」还原，你不需要输出段落数组。

第三步｜中文译文（两种模式二选一，严禁混用）
- 情形 (a)(b) 或逐句对照：每句英文的 zh 填该句对应中文，fullZh 填空字符串 ""。
- 情形 (c)(d) 或中文集中在独立译文框：逐句 zh 一律填空字符串 ""；把整框中文按中文句末标点（。！？）切成单句、去掉括号逐词注释和序号，再按原顺序拼接为一个字符串填入 fullZh（整篇中文译文）。
- 严禁把整框/整段中文塞进某一个 zh，严禁按出现顺序把译文框硬配到英文句子上，严禁把同一段中文重复填给多句，严禁自行翻译补齐。
- 中文译文（zh 或 fullZh）中只保留通顺的译文：原图夹在中文词后的（little）（girl）(put on) 等括号逐词注释、音标、栏目名必须全部删除，一个括号都不留（仅纯中文括号可保留）。
- 译文必须是通顺中文，严禁多写重复字/重复词（例如「遇到了了」「了了一匹狼」「的的红帽子」）；拼接 fullZh 时注意相邻两句衔接处不要重复同一个字，输出前逐句通读一遍，发现叠字立即删去多余的一个。
- 引号必须整块保留：英文原句引号内含多句时（如 One day, her mother says, “Take food to your grandma. She is sick.”），译文要把引号内的全部句子都放在同一对引号里，**只在引号内最后一句的句末标点之后才闭合引号**；严禁在中间句末提前闭合（错误示例：“把食物带给你外婆。”她生病了。 正确示例：“把食物带给你外婆。她生病了。”）。

输出：只输出合法 JSON（不要 markdown、不要任何解释）：
{"title":string, "level":"入门"|"初级"|"中级"|"高级"（无法判断可留空字符串 ""）, "fullZh":string, "sentences":[string], "lines":[{"t":string,"indent":true|false}]}
要求：
- sentences 是英文正文的逐句数组，按阅读顺序排列；lines 是英文正文的逐行抄录（每条含 t=该行文字、indent=该行是否有首行缩进）。
- 情形 (a)(b) 逐句对照时，sentences 元素写成 {"en":string,"zh":string} 且 fullZh 填空字符串 ""；情形 (c)(d) 独立译文框时，sentences 元素用纯英文字符串、fullZh 填整篇中文译文。
- fullZh 与逐句 zh 只能二选一填写，不能同时有内容；都无译文时两者都留空 ""。
- 多张图是同一篇短文的不同部分，按顺序拼接，不要重复、不要遗漏。
- 输出前逐项自检：sentences 与 lines 是否都与原文逐字一致（无漏词/改写、无多行合并/拆断）；lines 的 indent 是否只标在真正比其余行靠右的行首；fullZh 与逐句 zh 是否二选一、无整框塞入与重复、无括号注释；是否混入了词表或其它板块内容。`;

const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ---------- 解析模型返回的 JSON ---------- */
function extractWords(content) {
  if (!content) return [];
  let s = String(content).trim();
  // 去掉 ```json ... ``` 或 ``` ... ```
  s = s.replace(/^```(?:json)?\s*/i, '').replace(/```\s*$/i, '').trim();
  // 截取第一个 [ 到最后一个 ]
  const a = s.indexOf('['), b = s.lastIndexOf(']');
  if (a >= 0 && b > a) s = s.slice(a, b + 1);
  let arr;
  try { arr = JSON.parse(s); } catch (e) {
    // 退路：逐行解析
    return parseOcrText(content);
  }
  if (!Array.isArray(arr)) {
    if (Array.isArray(arr.words)) arr = arr.words;
    else return [];
  }
  return arr.map(x => ({
    en: String(x.en || x.word || x.term || '').trim(),
    phonetic: String(x.phonetic || x.ph || '').replace(/[\/]/g, '').trim(),
    pos: String(x.pos || x.part || '').trim(),
    zh: String(x.zh || x.meaning || x.chinese || '').trim(),
    ex: String(x.ex || x.example || x.sentence || '').trim()
  })).filter(x => x.en);
}

/* ---------- 无 key 时的本地解析（兜底，处理「en /ph/ pos. zh」或「en 中文」）---------- */
function parseOcrText(text) {
  const rows = [];
  for (let raw of String(text || '').split(/\r?\n/)) {
    raw = raw.trim();
    if (!raw) continue;
    const m = raw.match(/^([a-zA-Z][a-zA-Z'\-]+)\s*(?:\/\s*([^\/]+?)\s*\/)?\s*(?:([a-z]+\.)?\s*)?[\u4e00-\u9fff]/);
    const en = (raw.match(/^[a-zA-Z][a-zA-Z'\-]+/g) || [])[0] || '';
    const cjk = (raw.match(/[\u4e00-\u9fff][\u4e00-\u9fff，、；：！？\sA-Za-z0-9\-]*\u4e00-\u9fff|[一-鿿][一-鿿，、；：！？\sA-Za-z0-9\-]*/) || [''])[0] || '';
    if (en) rows.push({ en: en.toLowerCase(), phonetic: '', pos: '', zh: cjk.trim(), ex: '' });
  }
  return rows;
}

/* ---------- 视觉模型调用 ---------- */
async function visionOCR(buf, mime) {
  const b64 = buf.toString('base64');
  const dataUri = `data:${mime || 'image/jpeg'};base64,${b64}`;
  let content;
  if (VISION_PROVIDER === 'doubao') content = await callDoubaoVision(dataUri, OCR_PROMPT);
  else content = await callQwenVision(dataUri, OCR_PROMPT);
  return extractWords(content);
}

// 短文拍照识图：复用视觉模型，换用 PASSAGE_OCR_PROMPT，返回 {title, level, paragraphs}
// 支持多张图片（同一篇短文分多张拍）：buffers/mimes 为数组，按顺序合并成一篇完整短文
async function visionPassageOCR(buffers, mimes) {
  const dataUris = (buffers || []).map(function (b, i) {
    return `data:${mimes[i] || 'image/jpeg'};base64,${b.toString('base64')}`;
  });
  let content;
  if (VISION_PROVIDER === 'doubao') content = await callDoubaoVisionMulti(dataUris, PASSAGE_OCR_PROMPT);
  else content = await callQwenVisionMulti(dataUris, PASSAGE_OCR_PROMPT);
  // 段落边界由 extractPassage 按「逐行抄录 + 行首缩进」确定性还原，无需二次视觉调用
  return extractPassage(content);
}

// 多图视觉调用：content 数组中按顺序放多张 image_url，再跟文本提示
async function callQwenVisionMulti(dataUris, promptText) {
  const url = 'https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions';
  const content = dataUris.map(function (u) { return { type: 'image_url', image_url: { url: u } }; });
  content.push({ type: 'text', text: promptText || PASSAGE_OCR_PROMPT });
  const body = { model: VISION_MODEL, messages: [{ role: 'user', content: content }] };
  const r = await fetch(url, {
    method: 'POST',
    signal: AbortSignal.timeout(90000),
    headers: { 'Authorization': 'Bearer ' + API_KEY, 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  const j = await r.json();
  if (j.error) { const c = j.error.code || ''; throw new Error(`云端视觉识别失败[${c}]：${j.error.message || JSON.stringify(j.error)}`); }
  const out = j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content || '';
  try { recordUsage(VISION_MODEL, j.usage || null, false); } catch (_) {}
  return out;
}

async function callDoubaoVisionMulti(dataUris, promptText) {
  if (!ARK_ENDPOINT) throw new Error('豆包需配置 ARK_ENDPOINT');
  const url = 'https://ark.cn-beijing.volces.com/api/v3/chat/completions';
  const content = dataUris.map(function (u) { return { type: 'image_url', image_url: { url: u } }; });
  content.push({ type: 'text', text: promptText || PASSAGE_OCR_PROMPT });
  const body = { model: ARK_ENDPOINT, messages: [{ role: 'user', content: content }] };
  const r = await fetch(url, {
    method: 'POST',
    signal: AbortSignal.timeout(60000),
    headers: { 'Authorization': 'Bearer ' + API_KEY, 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  const j = await r.json();
  if (j.error) throw new Error(j.error.message || JSON.stringify(j.error));
  return j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content || '';
}

async function callQwenVision(dataUri, promptText) {
  const url = 'https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions';
  // 兼容模式(OpenAI 格式)要求图像用 image_url 结构，不能用原生 {image:...}
  const body = {
    model: VISION_MODEL,
    messages: [{
      role: 'user',
      content: [
        { type: 'image_url', image_url: { url: dataUri } },
        { type: 'text', text: promptText || OCR_PROMPT }
      ]
    }]
  };
  const r = await fetch(url, {
    method: 'POST',
    signal: AbortSignal.timeout(60000),
    headers: { 'Authorization': 'Bearer ' + API_KEY, 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  const j = await r.json();
  if (j.error) { const c = j.error.code || ''; throw new Error(`云端视觉识别失败[${c}]：${j.error.message || JSON.stringify(j.error)}`); }
  const content = j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content || '';
  try { recordUsage(VISION_MODEL, j.usage || null, false); } catch (_) {}   // 模型池用量统计
  return content;
}

async function callDoubaoVision(dataUri, promptText) {
  if (!ARK_ENDPOINT) throw new Error('豆包需配置 ARK_ENDPOINT');
  const url = 'https://ark.cn-beijing.volces.com/api/v3/chat/completions';
  const body = {
    model: ARK_ENDPOINT,
    messages: [{ role: 'user', content: [{ type: 'image_url', image_url: { url: dataUri } }, { type: 'text', text: promptText || OCR_PROMPT }] }]
  };
  const r = await fetch(url, {
    method: 'POST',
    signal: AbortSignal.timeout(30000),
    headers: { 'Authorization': 'Bearer ' + API_KEY, 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  const j = await r.json();
  if (j.error) throw new Error(j.error.message || JSON.stringify(j.error));
  const content = j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content || '';
  return content;
}

// 剥离中文译文中的括号逐词注释/音标（如（little）(put on)（/lɪtl/））；纯中文括号内容保留；并折叠误重复的虚词
function stripGlosses(s) {
  return dedupeZh(String(s || '')
    .replace(/[（(]\s*[^）)]*[A-Za-z\u0250-\u02AFˈˌ:][^）)]*\s*[）)]/g, '')
    .replace(/\s{2,}/g, ' ')
    .trim());
}
// 折叠中文译文里误重复的虚词/量词（遇到了了 → 遇到了；的的 → 的）；叠词如「一个个」「看看」「常常」不受影响，「的的确确」保留
function dedupeZh(s) {
  let t = String(s || '');
  const keep = [];
  t = t.replace(/的的确确/g, function (m) { keep.push(m); return '\u0000' + (keep.length - 1) + '\u0000'; });
  t = t.replace(/([了的地得在是和与就都也又再很这那])\1+/g, '$1');
  t = t.replace(/\u0000(\d+)\u0000/g, function (_, i) { return keep[+i]; });
  return t;
}
// 把模型误合并的多句英文拆成逐句（句末标点 + 空白 + 大写/开引号）；引号未闭合处不拆，避免拆断引语
function splitEnglishSentences(en) {
  const s = String(en || '').trim();
  if (!s) return [];
  const out = [];
  let last = 0;
  const re = /([.!?]["'”’]?)\s+(?=[A-Z“"‘'])/g;
  let m;
  while ((m = re.exec(s)) !== null) {
    const end = m.index + m[1].length;
    const seg = s.slice(last, end);
    const dq = (seg.match(/"/g) || []).length;
    const open = (seg.match(/“/g) || []).length + Math.ceil(dq / 2);
    const close = (seg.match(/”/g) || []).length + Math.floor(dq / 2);
    if (open > close) continue; // 仍在引号内，不拆
    if (seg.trim()) out.push(seg.trim());
    last = m.index + m[0].length;
  }
  const tail = s.slice(last).trim();
  if (tail) out.push(tail);
  return out;
}
// 按段首句文本在逐句数组中定位下标（忽略标点/引号/大小写差异）
function matchSentenceIndex(sents, first) {
  const norm = s => String(s || '').replace(/[\s“”"'‘’.,!?;:]/g, '').toLowerCase();
  const key = norm(first).slice(0, 28);
  if (!key) return -1;
  for (let i = 0; i < sents.length; i++) {
    const n = norm(sents[i].en);
    if (n === key || n.indexOf(key) === 0 || key.indexOf(n) === 0) return i;
  }
  return -1;
}
// 估算一行英文的排版宽度（em 近似）：用于判断「上一行是否排满」。段落末行通常明显短于整栏宽度，自动折行的行接近排满
function lineWidthEm(s) {
  let t = 0;
  for (const ch of String(s || '')) {
    if (ch === ' ') t += 0.30;
    else if ('iljtfIr.,\'’`!:;|()[]"“”'.indexOf(ch) >= 0) t += (ch === 'r' ? 0.36 : 0.32);
    else if ('mwMW'.indexOf(ch) >= 0) t += 0.90;
    else if (ch >= 'A' && ch <= 'Z') t += 0.72;
    else if (ch >= '0' && ch <= '9') t += 0.58;
    else t += 0.55;
  }
  return t;
}
// 按「逐行抄录 + 行首缩进 + 上一行是否排满」确定性还原段落起始句下标：lines=[{t,indent}] → 段首句在 sents 中的下标
function segmentByLines(sents, lines) {
  if (!Array.isArray(sents) || !sents.length || !Array.isArray(lines) || !lines.length) return null;
  const norm = function (s) { return String(s || '').toLowerCase().replace(/[\s"'“”‘’.,!?;:()\-–—]/g, ''); };
  let full = '';
  const offs = [];
  lines.forEach(function (L) {
    const t = norm(L && L.t);
    offs.push({ start: full.length, end: full.length + t.length, indent: !!(L && L.indent), w: lineWidthEm(L && L.t) });
    full += t;
  });
  if (full.length < 10) return null;
  // 邻域最大行宽（±6 行），用于判断某一行是否排满
  const localMax = function (i) {
    const a = Math.max(0, i - 6), b = Math.min(offs.length - 1, i + 5);
    let mx = 0;
    for (let k = a; k <= b; k++) if (offs[k].w > mx) mx = offs[k].w;
    return mx || 1;
  };
  const starts = [0];
  let cursor = 0, matched = 0;
  sents.forEach(function (s, si) {
    const key = norm(s && s.en);
    if (!key) return;
    const probe = key.slice(0, 24);
    let pos = full.indexOf(probe, cursor);
    if (pos < 0) pos = full.indexOf(probe);
    if (pos < 0) return;
    matched++;
    cursor = pos + 1;
    if (si === 0) return;
    let li = -1;
    for (let k = 0; k < offs.length; k++) {
      if (pos >= offs[k].start - 1 && pos <= offs[k].start + 1) { li = k; break; }
    }
    if (li <= 0) return;
    const ratio = offs[li - 1].w / localMax(li - 1);
    const veryShort = ratio < 0.55;          // 上一行明显没排满 → 必为段末
    const shortPrev = ratio < 0.88;          // 上一行未排满（需模型缩进标记确认，防大写行首误判）
    if (veryShort || (shortPrev && offs[li].indent)) starts.push(si);
  });
  if (matched < Math.max(1, Math.ceil(sents.length * 0.8))) return null; // 行文本与句子对不上时放弃，回退主识别
  return Array.from(new Set(starts)).sort(function (a, b) { return a - b; });
}
// 解析视觉模型返回的短文 JSON，规范化为 {title, level, fullZh, paragraphs:[[{en,zh}]]}
function extractPassage(content) {
  if (!content) return { title: '', level: '', fullZh: '', paragraphs: [] };
  let s = String(content).trim();
  s = s.replace(/^```(?:json)?\s*/i, '').replace(/```\s*$/i, '').trim();
  const a = s.indexOf('{'), b = s.lastIndexOf('}');
  if (a >= 0 && b > a) s = s.slice(a, b + 1);
  let obj;
  try { obj = JSON.parse(s); }
  catch (_) {
    // 容错：去尾逗号 + 补对象/数组元素间逗号后重试一次
    try { obj = JSON.parse(s.replace(/,\s*([\]\}])/g, '$1').replace(/\}\s*\{/g, '},{').replace(/\]\s*\[/g, '],[')); }
    catch (e2) { return { title: '', level: '', fullZh: '', paragraphs: [] }; }
  }
  if (!obj || (!Array.isArray(obj.sentences) && !Array.isArray(obj.paragraphs))) return { title: '', level: '', fullZh: '', paragraphs: [] };
  const base = { title: (obj.title || '').trim(), level: (obj.level || '').trim(), fullZh: stripGlosses(obj.fullZh) };
  const paragraphs = [];
  if (Array.isArray(obj.sentences)) {
    // 新契约：扁平逐句 + 段首下标，按 paraStarts 还原段落
    const sents = [];
    (obj.sentences || []).forEach(function (x) {
      const en = typeof x === 'string' ? x.trim() : String(x.en || '').trim();
      const zh = stripGlosses(typeof x === 'string' ? '' : x.zh);
      splitEnglishSentences(en).forEach(function (part, i) {
        sents.push({ en: part, zh: i === 0 ? zh : '' });
      });
    });
    let idx = [];
    let linesNorm = [];
    let byLines = null;
    if (Array.isArray(obj.lines) && obj.lines.length) {
      linesNorm = obj.lines.map(function (L) {
        return {
          t: String((L && (L.t || L.text)) || '').trim(),
          indent: !!(L && (L.indent === true || L.indent === 'true'))
        };
      }).filter(function (L) { return L.t; });
      byLines = segmentByLines(sents, linesNorm);
    }
    if (byLines && byLines.length) {
      idx = byLines;
    } else if (Array.isArray(obj.paraFirsts) && obj.paraFirsts.length) {
      idx = obj.paraFirsts.map(function (f) { return matchSentenceIndex(sents, f); })
        .filter(function (n) { return n >= 0 && n < sents.length; });
    } else if (Array.isArray(obj.paraStarts)) {
      idx = obj.paraStarts.map(Number)
        .filter(function (n) { return Number.isInteger(n) && n >= 0 && n < sents.length; });
    }
    if (linesNorm.length) base.lines = linesNorm;
    const starts = Array.from(new Set([0].concat(idx))).sort(function (a, b) { return a - b; });
    starts.forEach(function (st, k) {
      const end = k + 1 < starts.length ? starts[k + 1] : sents.length;
      const part = sents.slice(st, end);
      if (part.length) paragraphs.push(part);
    });
  } else {
    // 兼容旧契约：嵌套 paragraphs
    (obj.paragraphs || []).forEach(function (para) {
      const sents = [];
      (para || []).forEach(function (s2) {
        const en = typeof s2 === 'string' ? s2.trim() : String(s2.en || '').trim();
        const zh = stripGlosses(typeof s2 === 'string' ? '' : s2.zh);
        splitEnglishSentences(en).forEach(function (part, i) {
          sents.push({ en: part, zh: i === 0 ? zh : '' });
        });
      });
      if (sents.length) paragraphs.push(sents);
    });
  }
  return Object.assign(base, { paragraphs: paragraphs });
}

/* ---------- 无 key 本地 Tesseract 兜底 ---------- */
let _tesseract = null;
async function localOCR(buf, mime) {
  try {
    if (!_tesseract) _tesseract = require('tesseract.js');
  } catch (e) {
    throw new Error('未安装 tesseract.js（可选依赖），且无 API Key，无法做本地识别。请配置云端 Key，或用「批量导入」粘贴 AI 文本。');
  }
  const { data } = await _tesseract.recognize(buf, 'eng+chi_sim', { logger: () => {} });
  return parseOcrText(data.text);
}

/* ---------- 语音识别：通义 Paraformer（异步轮询）---------- */
async function asrQwen(audioUrl) {
  // dashscope transcription 接口只接受公网 URL（不支持 file://），audioUrl 为后端中转公网地址
  const taskBody = {
    model: ASR_MODEL,
    input: { file_urls: [audioUrl] },
    parameters: { language_hints: ['zh', 'en'] }
  };
  const r = await fetch('https://dashscope.aliyuncs.com/api/v1/services/audio/asr/transcription', {
    method: 'POST',
    signal: AbortSignal.timeout(30000),
    headers: { 'Authorization': 'Bearer ' + API_KEY, 'Content-Type': 'application/json', 'X-DashScope-Async': 'enable' },
    body: JSON.stringify(taskBody)
  });
  const j = await r.json();
  if (j.code) throw new Error(j.message || JSON.stringify(j));
  const taskId = j.output && j.output.task_id;
  if (!taskId) throw new Error('创建识别任务失败：' + JSON.stringify(j));
  for (let i = 0; i < 50; i++) {
    await sleep(1000);
    const s = await fetch('https://dashscope.aliyuncs.com/api/v1/tasks/' + taskId, {
      signal: AbortSignal.timeout(10000),
      headers: { 'Authorization': 'Bearer ' + API_KEY }
    });
    const sj = await s.json();
    const st = sj.output && sj.output.task_status;
    if (st === 'SUCCEEDED') {
      const resultUrl = sj.output.results && sj.output.results[0] && sj.output.results[0].transcription_url;
      if (!resultUrl) throw new Error('转写完成但无结果地址');
      const t = await (await fetch(resultUrl)).json();
      const text = (t.transcripts && t.transcripts[0] && t.transcripts[0].text) || t.text || '';
      try { recordUsage(ASR_MODEL, null, false); } catch (_) {}             // 模型池用量统计
      // 没有有效语音时 Paraformer 会返回字面量 “SUCCESS_WITH_NO_VALID_FRAGMENT”，当作空识别（前端提示“没识别到声音”）
      if (/SUCCESS_WITH_NO_VALID_FRAGMENT|NO_VALID_FRAGMENT/i.test(text)) return '';
      return text;
    }
    if (st === 'FAILED') {
      const detail = (sj.output && (sj.output.message || sj.output.task_status_message)) || sj.message || JSON.stringify(sj).slice(0, 200);
      // 同上：偶尔以 FAILED 形式返回“无片段”，按空识别处理，避免误报成错误
      if (/SUCCESS_WITH_NO_VALID_FRAGMENT|NO_VALID_FRAGMENT/i.test(detail)) return '';
      throw new Error(detail); // 不再加“识别失败：”前缀，由前端统一加，避免双重前缀
    }
  }
  throw new Error('识别超时');
}

function mimeFromExt(ext) {
  return ({ wav: 'audio/wav', mp3: 'audio/mpeg', pcm: 'audio/pcm', flac: 'audio/flac', m4a: 'audio/mp4', webm: 'audio/webm', ogg: 'audio/ogg' }[ext] || 'audio/webm');
}

/* ---------- 异步任务（避免 Render 代理 25-30s 超时导致 502）---------- */
const tasks = new Map();
function newTask() {
  const id = Math.random().toString(36).slice(2, 10) + Date.now().toString(36);
  tasks.set(id, { status: 'processing', startedAt: Date.now() });
  if (tasks.size > 200) tasks.delete(tasks.keys().next().value);
  return id;
}
function finishTask(id, patch) { const t = tasks.get(id); if (t) Object.assign(t, patch); }
function consumeTask(id) { const t = tasks.get(id); if (t) { if (t.status === 'done' || t.status === 'error') tasks.delete(id); } return t; }

// 临时音频中转：录音以随机 token 存内存，暴露公开 GET 路由，供 dashscope 下载转写
// 原因：dashscope transcription 接口只接受公网 URL，不支持 file:// 引用，故用本服务公网地址中转
const audioStore = new Map(); // token -> { buf, ext, ts }
function setAudio(token, buf, ext) { audioStore.set(token, { buf, ext, ts: Date.now() }); if (audioStore.size > 100) { const k = audioStore.keys().next().value; audioStore.delete(k); } }
function getAudio(token) { const a = audioStore.get(token); if (a) audioStore.delete(token); return a; }

/* ---------- 免费数据源薄代理（零成本 · 与付费 OCR/ASR 完全独立） ----------
 * 仅代理免费、无需 Key 的公开数据源，用于「开口说」换一批/更多，不碰 DashScope、不花钱。
 *  - GET /free-sentence ?q=主题词&limit=    → Tatoeba 英中双语例句（真实母语句子+人工中文，服务端缓存，失败回退空）
 *  - GET /free-dialog   ?offset=            → 本地适龄对话子集随机抽（DailyDialog 风格自编）
 *  - GET /free-passage  ?offset=            → 本地分级短文随机抽
 * 前端约定：所有免费源请求都走与 OCR/ASR 相同的 cloudUrl（Render 后端），无需新增配置。
 */
const _freeCache = new Map(); // key -> { ts, data }
const FREE_CACHE_TTL = 6 * 60 * 60 * 1000; // 6 小时
function freeCacheGet(key) {
  const c = _freeCache.get(key);
  if (c && Date.now() - c.ts < FREE_CACHE_TTL) return c.data;
  return null;
}
function freeCacheSet(key, data) {
  _freeCache.set(key, { ts: Date.now(), data });
  if (_freeCache.size > 300) { const k = _freeCache.keys().next().value; _freeCache.delete(k); }
}
function shuffle(arr) {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; }
  return a;
}
// Tatoeba 英中双语例句（真实母语者句子 + 人工中文翻译，权威、适龄、免费、CC-BY）。
// 浏览器直连 CORS 不稳且国内常不可达，故经后端代理并缓存。
// 当前 API：GET /v1/sentences?lang=eng&q="词"&trans:lang=cmn&word_count=3-9&sort=random
//  - q 用双引号包裹 = 精确包含该词；word_count=3-9 只取短句（更适合孩子跟读）
//  - sort=random 增加多样；trans:lang=cmn 只返回带中文翻译的句子
// 响应结构：{ data:[ { text:"英文", translations:[ { text:"中文", lang:"cmn" } ] } ] }
const _BAD_WORDS = /(sex|porn|drug|kill|die|dead|blood|war|fuck|shit|ass|bitch|hell|damn|wtf|rape|weed|alcohol|drunk|smoke|gun|murder|naked|nude|breast|penis|vagina|condom|pregnant|abortion|suicide|stupid|idiot)/i;

// 繁→简转换：Tatoeba 返回的中文翻译是繁体，孩子/家长更习惯简体，故服务端统一转简体。
// opencc-js 为纯 JS、零成本；若未安装则跳过转换（不影响主流程，仅显示繁体，绝不让进程崩溃）。
let _toSimp = null, _convInit = false;
function toSimplified(text) {
  if (!text) return text;
  if (!_convInit) {
    _convInit = true;
    try {
      const OpenCC = require('opencc-js');
      _toSimp = OpenCC.Converter({ from: 'tw', to: 'cn' });
      console.log('[加贝] opencc-js 已加载，Tatoeba 繁体中文将自动转简体。');
    } catch (e) {
      console.warn('[WARN] 未检测到 opencc-js，Tatoeba 繁体中文将不转简体。如需简体，请执行 `npm install opencc-js` 后重新部署。');
      _toSimp = null;
    }
  }
  if (_toSimp) { try { return _toSimp(text); } catch (e) { return text; } }
  return text;
}

async function fetchTatoeba(q, limit) {
  const safeQ = String(q || '').trim().toLowerCase();
  if (!safeQ) return [];
  const url = 'https://api.tatoeba.org/v1/sentences?lang=eng&q=' + encodeURIComponent('"' + safeQ + '"') +
    '&trans:lang=cmn&word_count=3-9&sort=random&limit=' + (parseInt(limit) || 8);
  const r = await fetch(url, { signal: AbortSignal.timeout(12000), headers: { 'Accept': 'application/json' } });
  if (!r.ok) throw new Error('tatoeba http ' + r.status);
  const j = await r.json();
  const rows = (j && Array.isArray(j.data) ? j.data : []).map(function (it) {
    const zhRaw = (it.translations && it.translations[0] && it.translations[0].text) || '';
    return { en: (it.text || '').trim(), zh: toSimplified(zhRaw.trim()) };
  }).filter(function (x) {
    // 只保留：含目标词、有中文翻译、不含不良词（给孩子用的轻量把关）
    return x.en && x.zh && x.en.toLowerCase().includes(safeQ) && !_BAD_WORDS.test(x.en);
  });
  return rows;
}

// 服务端代理 Free Dictionary API：为「主题词库」稳定补全音标/例句/词性（国内可达、零成本）。
// 浏览器直连 dictionaryapi.dev 在国外/家庭网络常超时（表现为“离线”），故改由后端代理并缓存。
async function fetchDictApi(word, acc) {
  const w = String(word || '').trim().toLowerCase();
  const url = 'https://api.dictionaryapi.dev/api/v2/entries/en/' + encodeURIComponent(w);
  const r = await fetch(url, { signal: AbortSignal.timeout(10000), headers: { 'Accept': 'application/json' } });
  if (!r.ok) throw new Error('dict http ' + r.status);
  const d = await r.json();
  if (!Array.isArray(d) || !d[0] || d[0].title) throw new Error('dict notfound');
  // dictionaryapi.dev 返回同一词的多个词条版本（数组），音标/例句常分布在后面版本，
  // 需全量遍历所有版本取第一个非空字段，否则像 cat 这类主词条首义无例句会返回空。
  // 同时：该源的「顶层 phonetic」与「phonetics[0].text」默认是英式（英式 RP），
  // 美式音标藏在 audio 链接含 -us 的 phonetics 条目里。按用户口音优先选对应音标。
  let wordOut = '', phonetic = '', phoneticUS = '', phoneticUK = '', pos = '', example = '';
  const a = (acc || 'en-US').toLowerCase();
  const wantUS = a.indexOf('us') >= 0;
  const wantUK = a.indexOf('gb') >= 0;
  for (const ent of d) {
    if (!wordOut && ent.word) wordOut = ent.word;
    if (!phonetic) {
      if (ent.phonetic) phonetic = ent.phonetic;
      else (ent.phonetics || []).forEach(function (ph) { if (!phonetic && ph.text) phonetic = ph.text; });
    }
    (ent.phonetics || []).forEach(function (ph) {
      if (!ph.text) return;
      const audio = (ph.audio || '').toLowerCase();
      if (!phoneticUS && /(^|[-_])(us|american)/.test(audio)) phoneticUS = ph.text;
      if (!phoneticUK && /(^|[-_])(uk|gb|british)/.test(audio)) phoneticUK = ph.text;
    });
    for (const m of (ent.meanings || [])) {
      if (!pos) pos = m.partOfSpeech || '';
      for (const df of (m.definitions || [])) {
        if (!example && df.example) example = df.example;
      }
    }
    if (phonetic && pos && example) break; // 三个字段都拿到就提前结束
  }
  // 按口音选音标：美式优先用含 -us 的音标，英式优先用含 -uk/-gb 的；取不到则回退默认（英式）
  let chosen = phonetic;
  if (wantUS && phoneticUS) chosen = phoneticUS;
  else if (wantUK && phoneticUK) chosen = phoneticUK;
  return { word: wordOut || w, phonetic: chosen, phoneticUS: phoneticUS, phoneticUK: phoneticUK, pos: pos, example: example };
}
app.get('/free-word', async (req, res) => {
  const w = String(req.query.w || '').slice(0, 40).trim();
  const acc = String(req.query.acc || 'en-US').slice(0, 8).trim() || 'en-US';
  if (!w) return res.json({ ok: true, w: '', phonetic: '', pos: '', example: '' });
  const key = 'word:v3:' + acc + ':' + w;
  const cached = freeCacheGet(key);
  if (cached) return res.json(Object.assign({ ok: true, w: w, cached: true }, cached));
  try {
    const d = await fetchDictApi(w, acc);
    freeCacheSet(key, d);
    res.json(Object.assign({ ok: true, w: w }, d));
  } catch (e) {
    // 代理失败不致命：返回空，前端回退到“仅中文释义”并提示手动填写
    res.json({ ok: false, w: w, phonetic: '', pos: '', example: '', error: (e && e.message || String(e)) });
  }
});

app.get('/free-sentence', async (req, res) => {
  const q = String(req.query.q || '').slice(0, 40).trim();
  const limit = parseInt(req.query.limit) || 8;
  if (!q) return res.json({ ok: true, q: '', items: [], note: 'no-query' });
  const key = 'sent:' + q.toLowerCase();
  const cached = freeCacheGet(key);
  if (cached) return res.json({ ok: true, q: q, items: cached, cached: true });
  try {
    const items = await fetchTatoeba(q, limit);
    freeCacheSet(key, items);
    res.json({ ok: true, q: q, items: items });
  } catch (e) {
    // 代理失败不致命：返回空，前端回退到离线精选集
    res.json({ ok: false, q: q, items: [], error: (e && e.message || String(e)) });
  }
});

// 本地适龄对话 / 短文子集（与前端 assets/data 同源思路，但放在后端便于“换一批”随机且离线）
let _ddSafe = null, _pgSafe = null;
try { _ddSafe = require('./dailydialog_safe.json'); } catch (e) { _ddSafe = []; }
// 内置短文库：直接内联，保证部署 server.js 这一个文件就必然带中文翻译（zh 与 lines 逐句对应）。
// 若外部 passages_safe.json 存在且确实含中文，则优先用外部（便于后续扩展）；否则回退内联版本。
const BUILTIN_PASSAGES = [
  { title:"My Red Cat", level:"入门", lines:["I have a small red cat.","Her name is Mimi.","She likes to sleep on my bed.","Every morning she says meow to me.","I love my little red cat."],
    zh:["我有一只小小的红猫。","她的名字叫咪咪。","她喜欢睡在我的床上。","每天早晨她都对我喵喵叫。","我爱我的小红猫。"] },
  { title:"A Sunny Day", level:"入门", lines:["Today is a sunny day.","The sky is blue and the sun is warm.","I go to the park with my friend.","We run and laugh on the green grass.","We are very happy."],
    zh:["今天是个晴天。","天空蓝蓝的，阳光暖暖的。","我和朋友一起去公园。","我们在绿草地上奔跑欢笑。","我们特别开心。"] },
  { title:"My School", level:"初级", lines:["My school is big and clean.","There are many classrooms and a library.","My teacher is kind and patient.","I read books and make new friends at school.","I like going to school every day."],
    zh:["我的学校又大又干净。","有很多教室和一个图书馆。","我的老师既善良又有耐心。","我在学校读书，还交到了新朋友。","我每天都喜欢去上学。"] },
  { title:"The Little Dog", level:"初级", lines:["A little dog is lost in the street.","He looks sad and hungry.","A boy gives him some water and bread.","The dog wags his tail to say thank you.","Now they are good friends."],
    zh:["一只小狗在街上迷路了。","它看起来又伤心又饿。","一个男孩给了它一些水和面包。","小狗摇着尾巴说谢谢。","现在它们成了好朋友。"] },
  { title:"Apple Tree", level:"初级", lines:["We plant a small apple tree in spring.","We water it when the sun is hot.","In autumn the tree has red apples.","My mother makes a sweet apple pie.","The whole family enjoys the pie together."],
    zh:["春天我们种下一棵小苹果树。","太阳热的时候我们给它浇水。","秋天树上结满了红苹果。","妈妈做了一个香甜的苹果派。","全家人一起分享这个派。"] },
  { title:"My Family", level:"初级", lines:["There are four people in my family.","My father is a doctor and my mother is a teacher.","My sister and I go to the same school.","We eat dinner and talk about our day.","I feel warm and safe with my family."],
    zh:["我家有四口人。","爸爸是医生，妈妈是老师。","姐姐和我在同一所学校。","我们一边吃晚饭，一边聊今天的事。","和家人在一起我觉得温暖又安心。"] },
  { title:"Rainy Morning", level:"中级", lines:["It is raining when I wake up in the morning.","The rain taps softly on the window.","I put on my yellow raincoat and boots.","On the way to school I see a small frog.","Rainy days can be quiet and beautiful too."],
    zh:["早上我醒来时，外面正在下雨。","雨点轻轻敲打着窗户。","我穿上黄色的雨衣和雨靴。","上学路上我看见一只小青蛙。","雨天也可以安静又美好。"] },
  { title:"The Helpful Robot", level:"中级", lines:["My uncle makes a small robot at home.","The robot can sweep the floor and sing songs.","It helps my grandma carry light things.","We teach it to say hello in English.","Technology can be a good friend to people."],
    zh:["叔叔在家里做了一个小机器人。","机器人会扫地，还会唱歌。","它帮奶奶拿轻一点的东西。","我们教它用英语说你好。","科技也能成为人们的好朋友。"] },
  { title:"A Trip to the Zoo", level:"中级", lines:["Last Sunday our class visits the zoo.","We see tall giraffes and funny monkeys.","The panda eats bamboo slowly and looks cute.","Our teacher tells us to protect animals.","I learn a lot and want to come again."],
    zh:["上周日我们班去动物园玩。","我们看到了高高的长颈鹿和调皮的猴子。","熊猫慢吞吞地吃着竹子，样子真可爱。","老师告诉我们都要爱护动物。","我学到了很多，还想再来一次。"] },
  { title:"My Dream", level:"中级", lines:["When I grow up I want to be a pilot.","I will fly to many countries and see the world.","I will learn English well to talk with friends everywhere.","I will also help people who need a ride home.","I believe my dream can come true with hard work."],
    zh:["长大后我想当一名飞行员。","我要飞去很多国家，看看这个世界。","我要学好英语，和各地的朋友聊天。","我也会帮助那些需要回家的人。","我相信只要努力，梦想就能实现。"] },
  { title:"The Lost Star", level:"高级", lines:["One night a little star falls from the sky.","It lands quietly in a small quiet village.","A boy finds it and keeps it in a glass jar.","The star gives a soft light that makes him calm.","He lets it go so it can shine for everyone again."],
    zh:["一天夜里，一颗小星星从天上掉了下来。","它悄悄落在一个安静的小村庄里。","一个男孩发现了它，把它放进玻璃罐里。","星星发出柔和的光，让他感到平静。","他放它飞走，让它重新为所有人发光。"] },
  { title:"The Brave Little Boat", level:"高级", lines:["A small wooden boat sails far across the sea.","It meets big waves but never gives up.","A friendly dolphin shows the way home.","At last it reaches a warm and sunny shore.","The little boat learns that courage brings safe harbor."],
    zh:["一只小木船远远地航行在大海上。","它遇到巨大的海浪，却从不放弃。","一只友善的海豚为它指路回家。","终于，它抵达了温暖而阳光明媚的岸边。","小船明白了：勇气能带来安全的港湾。"] }
];
try {
  const ext = require('./passages_safe.json');
  _pgSafe = (ext && ext.length && ext.some(p => p && p.zh)) ? ext : BUILTIN_PASSAGES;
} catch (e) { _pgSafe = BUILTIN_PASSAGES; }

app.get('/free-dialog', (req, res) => {
  const offset = parseInt(req.query.offset) || 0;
  const pool = shuffle(_ddSafe || []);
  const pick = pool.slice(offset % Math.max(pool.length, 1), (offset % Math.max(pool.length, 1)) + 6);
  res.json({ ok: true, items: pick.length ? pick : (pool.slice(0, 6)) });
});

app.get('/free-passage', (req, res) => {
  const offset = parseInt(req.query.offset) || 0;
  const wantLevel = String(req.query.level || '').trim();
  let pool = shuffle(_pgSafe || []);
  // 按难度过滤（前端传 入门/初级/中级/高级；为空或命中不到则回退全部）
  if (wantLevel) {
    const matched = pool.filter(p => (p.level || '').includes(wantLevel));
    if (matched.length) pool = matched;
  }
  const pick = pool.slice(offset % Math.max(pool.length, 1), (offset % Math.max(pool.length, 1)) + 4);
  res.json({ ok: true, items: pick.length ? pick : (pool.slice(0, 4)) });
});

/* ---------- 路由 ---------- */
/* 轻量唤醒接口：用于 Render 免费实例冷启动时先被 ping 醒，再跑耗时任务 */
app.get('/ping', (req, res) => { res.json({ ok: true, pong: true, t: Date.now() }); });

/* 诊断接口：返回 API Key 脱敏元信息，不暴露完整 Key，用于排查「Incorrect API key」 */
app.get('/diag', (req, res) => {
  const raw = process.env.API_KEY || process.env.DASHSCOPE_API_KEY || '';
  const k = raw.trim();
  const effSource = process.env.API_KEY ? 'API_KEY'
    : process.env.DASHSCOPE_API_KEY ? 'DASHSCOPE_API_KEY' : 'none';
  res.json({
    hasApiKey: !!k,
    rawKeyLen: raw.length,                 // 原始（可能含 \r\n 等不可见字符）
    keyLen: k.length,                      // 清理首尾空白后
    hasInvisibleChars: raw.length !== k.length || /[\r\n\t]/.test(raw),
    keyPrefix: k.slice(0, 6), keySuffix: k.slice(-4),
    looksLikeDashscope: k.startsWith('sk-'),
    effectiveSource: effSource,
    apiKeySet: !!process.env.API_KEY,
    dashscopeKeySet: !!process.env.DASHSCOPE_API_KEY,
    visionProvider: VISION_PROVIDER, visionModel: VISION_MODEL, asrModel: ASR_MODEL,
    chatModels: ACTIVE_CHAT_MODELS, audioModels: ACTIVE_AUDIO_MODELS   // 语音直连池，便于部署后自检
  });
});

app.post('/ocr', upload.single('file'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: '未收到图片' });
  const id = newTask();
  const buf = req.file.buffer, mime = req.file.mimetype;
  (async () => {
    try {
      let words, source;
      if (API_KEY && VISION_PROVIDER !== 'none') {
        try {
          words = await visionOCR(buf, mime);
          source = 'vision:' + VISION_PROVIDER;
        } catch (e) {
          // 云端优先走视觉模型；失败直接报错，不再 fallback 本地 tesseract（Render 上 wasm 会崩溃）
          finishTask(id, { status: 'error', error: '云端视觉识别失败：' + (e && e.message || e) + '（请检查 API Key 是否有效、模型 ' + VISION_MODEL + ' 是否已开通）' });
          return;
        }
      } else {
        try {
          words = await localOCR(buf, mime);
          source = 'local-tesseract(no-key)';
        } catch (e) {
          finishTask(id, { status: 'error', error: e.message || String(e) });
          return;
        }
      }
      finishTask(id, { status: 'done', words: words || [], source });
    } catch (e) { finishTask(id, { status: 'error', error: e.message || String(e) }); }
  })();
  res.status(202).json({ taskId: id, status: 'processing' });
});

app.get('/ocr/status/:id', (req, res) => {
  const t = tasks.get(req.params.id);
  if (!t) return res.status(404).json({ error: '任务不存在或已过期，请重试' });
  if (t.status === 'processing' && Date.now() - t.startedAt > 120000) {
    tasks.delete(req.params.id);
    return res.status(408).json({ error: '识别超时（模型响应过慢），请用「批量导入」粘贴 AI 文本，或稍后重试' });
  }
  consumeTask(req.params.id);
  res.json(t);
});

// 短文拍照识图：复用 /ocr 的异步上传管道，换用视觉短文提示词，返回 {title, level, paragraphs}
// 支持多张图片（同一篇短文分多张拍）：表单字段名 images，最多 6 张，按顺序合并成一篇完整短文
app.post('/ocr-passage', upload.array('images', 6), (req, res) => {
  const files = (req.files && req.files.length) ? req.files : (req.file ? [req.file] : []);
  if (!files.length) return res.status(400).json({ error: '未收到图片' });
  const id = newTask();
  const buffers = files.map(f => f.buffer), mimes = files.map(f => f.mimetype);
  (async () => {
    try {
      if (!(API_KEY && VISION_PROVIDER !== 'none')) {
        finishTask(id, { status: 'error', error: '未配置视觉识别 Key（VISION_PROVIDER 设为 none 或无 API_KEY），无法做拍照识图。请改用「我自己写」手动粘贴。' });
        return;
      }
      let passage, source;
      try {
        passage = await visionPassageOCR(buffers, mimes);
        source = 'vision:' + VISION_PROVIDER;
      } catch (e) {
        finishTask(id, { status: 'error', error: '云端视觉识别失败：' + (e && e.message || e) + '（可能是免费额度用尽，请稍后重试或改用「我自己写」）' });
        return;
      }
      finishTask(id, { status: 'done', passage: passage || { title: '', level: '', fullZh: '', paragraphs: [] }, source: source });
    } catch (e) { finishTask(id, { status: 'error', error: e.message || String(e) }); }
  })();
  res.status(202).json({ taskId: id, status: 'processing' });
});

app.post('/asr', upload.single('file'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: '未收到音频' });
  if (!API_KEY || ASR_PROVIDER === 'none') {
    return res.status(400).json({ error: 'no-key', message: '未配置云端语音识别，请改用浏览器识别或在 .env 配置 ASR_PROVIDER=qwen 与 API_KEY。' });
  }
  const id = newTask();
  const buf = req.file.buffer, ext = (req.file.originalname.split('.').pop() || 'webm').toLowerCase();
  // 以随机 token 落地内存，构造公网 URL 供 dashscope 下载（transcription 仅支持公网 URL）
  const token = crypto.randomBytes(12).toString('hex');
  setAudio(token, buf, ext);
  const audioUrl = 'https://' + req.get('host') + '/audio/' + token;
  (async () => {
    try {
      const text = await asrQwen(audioUrl);
      finishTask(id, { status: 'done', text: text || '' });
    } catch (e) {
      finishTask(id, { status: 'error', error: e.message || String(e) });
    } finally {
      getAudio(token); // 无论成败都清理中转音频
    }
  })();
  res.status(202).json({ taskId: id, status: 'processing' });
});

// dashscope 下载中转音频（token 用后即焚，不可猜）
app.get('/audio/:token', (req, res) => {
  const a = getAudio(req.params.token);
  if (!a) return res.status(404).end();
  res.set('Content-Type', mimeFromExt(a.ext));
  res.send(Buffer.from(a.buf));
});

app.get('/asr/status/:id', (req, res) => {
  const t = tasks.get(req.params.id);
  if (!t) return res.status(404).json({ error: '任务不存在或已过期，请重试' });
  if (t.status === 'processing' && Date.now() - t.startedAt > 90000) {
    tasks.delete(req.params.id);
    return res.status(408).json({ error: '识别超时，请稍后重试或用「我已大声朗读」记录' });
  }
  consumeTask(req.params.id);
  res.json(t);
});

/* ---------- AI 口语陪练：文本对话模型 ----------
 * 新增长连接「和 AI 用英语聊天」：前端维护多轮 messages 发来，后端调文本对话模型接话。
 * 半引导 + 小学词为主偶尔初中词 + 美式 + 自信保护，prompt 由前端在 messages[0] 固化传入。
 *
 * 模型生命周期管理（重要）：阿里百炼会定期下线旧模型（如 qwen-turbo 已于 2026-10-10 下线）。
 * 因此后端内置 CHAT_MODELS 降级列表：按序尝试，遇到模型下线/额度耗尽/不可用等错误自动跳下一个，
 * 调用方无需改代码。新增/替换模型只改下面这个数组即可（顺序=优先级）。
 * 备注（2026-08 核实）：qwen-turbo 已确认 2026-10-10 下线 → 主力改 qwen3.6-flash（长期在架、免费、超快）。
 * ASR 说明（2026-10-15 家长与阿里云客服二次确认）：paraformer-v2 **并未下线**，批量识别功能可正常使用，
 *   故下方模型表把 paraformer-v2 标为 sunset 属误判，已改回 stable。此前"批量识别报识别失败"的排查方向应作废。
 */
// 对话模型降级池（顺序=优先级）。可经环境变量 CHAT_MODEL 覆盖首选项；CHAT_MODELS 覆盖整个池。
// 2026-08 官方核实（含下线公告 notice 2009/118434/117861 + 官方计费页 2712341）：
//  - 免费额度：百炼新用户每模型 100 万 tokens（90 天有效，华北2/北京），各版本独立额度 → 可叠加
//  - 已下线：qwen3.5-flash（2026-01-30）、qwen-turbo 旧快照等
//  - 2026-10-10 即将下线：qwen-turbo 全系、qwen3-max-preview、qwen3.6-max-preview、qwen3.6-max、
//    qwen3-max-2026-01-23 / qwen3-max-2025-09-23、qwq-plus、qwen-vl-max/plus 旧版、qwen-coder 系、paraformer 全系、
//    qwen-plus-0112、qwen-plus-1220、qwen-plus-2025-07-28、qwen-plus-2025-09-11、qwen-plus-2025-12-01-us（→ qwen3.7-plus）
//  - 重要：无日期版 qwen-plus 自 2026-01-20 起自动指向 qwen-plus-2025-12-01 快照（官方公告 117861）→ 安全
//  - 中国内地有 100 万免费额度、安全可叠加：qwen3.7-plus（最新最强中端，主力）、qwen3.7-flash（速度型）、
//    qwen-plus（自动=2025-12-01）、qwen-plus-2025-12-01（独立额度）、qwen3.6-plus、qwen3.6-flash（保底）
//  - qwen3.7-max 中国内地 API 免费额度未明示（网页端免费≠API）→ 不选，避免按量扣费
const CHAT_MODELS = (process.env.CHAT_MODELS && process.env.CHAT_MODELS.split(',').map(s=>s.trim()).filter(Boolean))
  || [ process.env.CHAT_MODEL || 'qwen3.7-plus',
       'qwen3.7-plus', 'qwen-plus', 'qwen-plus-2025-12-01',
       'qwen3.6-plus', 'qwen3.7-flash', 'qwen3.6-flash' ]
  .filter((v,i,a)=>a.indexOf(v)===i); // 去重，保留顺序

// 模型生命周期（防"用着用着模型下线"）：status=stable 稳定 / sunset 近期将下线 / retired 已下线。
// 依据 2026-08 官方公告核实（见上面 CHAT_MODELS 注释）：
// 规则：retired/sunset 一律不进实际调用池（"会下线的一律不用"）；前端模型池据此显示状态标签。
const MODEL_LIFECYCLE = {
  'qwen3.5-flash':           { status: 'retired', note: '已下线（2026-01-30）' },
  'qwen-turbo':              { status: 'retired', note: '已下线（2026-10-10）' },
  'qwen3-max-preview':       { status: 'sunset',  note: '即将下线（2026-10-10），用 qwen-max' },
  'qwen3.6-max-preview':     { status: 'sunset',  note: '即将下线（2026-10-10），用 qwen-max' },
  'qwen3-max-2026-01-23':    { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen3-max-2025-09-23':    { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen-coder-turbo':        { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen-coder-plus':         { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwq-plus':                { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen-vl-max':             { status: 'sunset',  note: '即将下线（2026-10-10），用 qwen3-vl-plus' },
  'qwen-vl-plus':            { status: 'sunset',  note: '即将下线（2026-10-10），用 qwen3-vl-plus' },
  'paraformer-v2':           { status: 'stable',  note: '批量识别主力（2026-10-15 家长与客服确认未下线，功能正常）' },
  'qwen3.6-max':             { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen3.6-max-preview':     { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen3.7-plus':            { status: 'stable',  note: '主力·最新中端·100万免费' },
  'qwen3.7-flash':           { status: 'stable',  note: '速度型·100万免费' },
  'qwen3.6-plus':            { status: 'stable',  note: '中端·100万免费' },
  'qwen-plus':               { status: 'stable',  note: '自动指向最新快照(2025-12-01)' },
  'qwen-plus-2025-12-01':    { status: 'stable',  note: '快照·当前版本' },
  'qwen-plus-0112':          { status: 'sunset',  note: '即将下线（2026-10-10）→ qwen-plus(自动新版)' },
  'qwen-plus-2025-07-28':    { status: 'sunset',  note: '即将下线（2026-10-10）→ qwen-plus(自动新版)' },
  'qwen-plus-2025-09-11':    { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen-plus-1220':          { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen-plus-2025-12-01-us': { status: 'sunset',  note: '即将下线（2026-10-10）' },
  'qwen-flash':              { status: 'stable',  note: '速度型（备用）' },
  'qwen-flash-2025-07-28':   { status: 'stable',  note: '' },
  'qwen-flash-2026-01-25':   { status: 'stable',  note: '' },
  'qwen-long':               { status: 'stable',  note: '长上下文 256K' },
  'qwen-max':                { status: 'stable',  note: '旗舰·额度小慎用' },
  'qwen3.6-flash':           { status: 'stable',  note: '保底' },
  'paraformer-realtime-v2':  { status: 'stable',  note: '实时识别主力' },
  'qwen3-vl-plus':           { status: 'stable',  note: '视觉识别' },
  'qwen-audio-3.0-tts-flash':{ status: 'retired', note: '已停用（2026-10-15）·按 token 计费无免费额度，/tts 已关闭，发音改用免费 Edge/百度/有道' },
  // 语音直连（Omni 音频大模型）：现役三款进池；停更/体验版一律标 sunset|retired 不进调用池
  'qwen3.5-omni-plus':       { status: 'stable',  note: '语音直连·旗舰·100万免费' },
  'qwen3.5-omni-flash':      { status: 'stable',  note: '语音直连·主力·100万免费' },
  'qwen3-omni-flash':        { status: 'stable',  note: '语音直连·最便宜·100万免费' },
  'qwen-omni-turbo':         { status: 'sunset',  note: '旧版停更，官方建议新项目用 Qwen3.5-Omni → 不进调用池' },
  'qwen-audio-turbo':        { status: 'retired', note: '仅供免费体验，官方建议迁 Omni' },
  'qwen2-audio-instruct':    { status: 'retired', note: '仅供免费体验，官方建议迁 Omni' }
};
// 实际调用池：过滤掉已下线/即将下线的模型（保底：若全被过滤则退回原池，避免空池）
const CHAT_POOL = (CHAT_MODELS.filter(m => {
  const lc = MODEL_LIFECYCLE[m] || {};
  return lc.status !== 'retired' && lc.status !== 'sunset';
})).concat([]);
const ACTIVE_CHAT_MODELS = CHAT_POOL.length ? CHAT_POOL : CHAT_MODELS;

/* ---------- 语音直连：Omni 音频模型池（与上面的纯文本池完全独立） ----------
 * 「路线 A」：孩子说完一句，把【原始音频】直接发给音频大模型，模型听懂后回文字（不再只给 ASR 文字）。
 * 两个池各自降级、各自计免费额度，互不干扰。
 *
 * 选型依据（2026-08/09 官方全模态文档 + 计费页核实）：
 *  - 只选「当前代主力」：qwen3.5-omni-plus / qwen3.5-omni-flash / qwen3-omni-flash，
 *    均活跃维护、未进任何下线清单、各 100 万 tokens 免费额度（华北2 北京、90 天有效）→ 叠加 300 万。
 *  - 刻意排除 qwen-omni-turbo：官方已标「旧版不再更新，新项目建议用 Qwen3.5-Omni」→ 停更模型有下线风险
 *    （用户决策：会下线的一律不用），仅在 MODEL_LIFECYCLE 标 sunset，不进调用池。
 *  - 刻意排除 qwen-audio-turbo / qwen2-audio-instruct：官方明确「仅供免费体验、额度用完不可调用且不付费」，
 *    且 Qwen-Audio 历史主线已进入下线清单 → 不符合「近期不下线」。
 *  - 日期快照版（qwen3.5-omni-plus-2026-03-15 等）理论各自带独立 100 万额度；待控制台确认后
 *    可用 AUDIO_CHAT_MODELS 环境变量直接追加，无需改代码。
 *
 * 官方硬约束（影响实现，勿改）：
 *  1) stream 必须为 true，否则报错；
 *  2) 一条 user 消息只能带「文字 + 一种额外模态」→ 只把最新一轮传音频，历史全部走文字（也最省 token）；
 *  3) assistant 消息只支持文字；
 *  4) modalities 固定 ["text"]：只回文字，语音仍由免费 Edge TTS 朗读（省钱、音质一致）；
 *  5) Omni 会「解释所有声音」（音乐、环境音也会描述）→ system prompt 必须明确只回应人声。
 */
const AUDIO_CHAT_MODELS = (process.env.AUDIO_CHAT_MODELS && process.env.AUDIO_CHAT_MODELS.split(',').map(s=>s.trim()).filter(Boolean))
  || ['qwen3.5-omni-plus', 'qwen3.5-omni-flash', 'qwen3-omni-flash']
  .filter((v,i,a)=>a.indexOf(v)===i);
const AUDIO_POOL = AUDIO_CHAT_MODELS.filter(m => {
  const lc = MODEL_LIFECYCLE[m] || {};
  return lc.status !== 'retired' && lc.status !== 'sunset';
});
const ACTIVE_AUDIO_MODELS = AUDIO_POOL.length ? AUDIO_POOL : AUDIO_CHAT_MODELS;

// 挂在音频轮次上的固定指令：让模型以音频为准，并忽略非人声（Omni 默认会描述一切声音）
const AUDIO_LISTEN_HINT = '（上面这段音频是孩子刚说的英语。请以音频内容为准来理解并回应；忽略环境噪音、回声或任何其他声音。只回应孩子本人说的话。）';

// 判断某模型错误是否属于「该模型不可用，应跳过尝试下一个」
function isModelFatal(code, msg){
  const m = String(msg||'').toLowerCase();
  const c = String(code||'').toLowerCase();
  // 模型下线 / 不存在 / 额度耗尽 / 权限不足 → 跳下一个
  return /model.*(not exist|decommission|retir|deprecat|not found)|invalid.*model|model_not_found| Model.*not.*support/i.test(m)
      || /quota|rate.?limit|exceed|throttl|account.*not.*open|unsupported|not.*allow/i.test(m)
      || c.includes('model') || c.includes('quota') || c.includes('throttl');
}

async function chatQwen(messages, tried, maxTokens, timeoutMs) {
  tried = tried || [];
  // 从池里挑第一个还没试过的模型（池已过滤掉已下线/即将下线模型）
  const model = ACTIVE_CHAT_MODELS.find(m => !tried.includes(m));
  if (!model) throw new Error('所有对话模型均不可用（可能全部下线或额度耗尽），请检查 CHAT_MODELS 配置或 DashScope 账户。');
  const url = 'https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions';
  const body = {
    model: model,
    messages: messages,
    temperature: 0.7,
    max_tokens: maxTokens || 2000, // 私聊/短文用 2000；AI 出卷分节（阅读4篇/完形15空/双作文）由 /chat-task 传 4000 防截断
    stream: true, // 流式输出：首 token 极快，前端边收边朗读，消除"整段等"
    // 关键：qwen3.6-flash 默认走 thinking，首 token 慢；必须用【顶层】 enable_thinking:false 关闭。
    // 注意不能用 extra_body（那是 OpenAI Python SDK 的写法；原生 fetch 直接发 JSON 时 extra_body 会被服务端忽略，
    // 导致 thinking 从未关闭、每次回复都慢好几秒——2026-08-25 实测修正）。
    enable_thinking: false
  };
  let r;
  try {
    r = await fetch(url, {
      method: 'POST',
      signal: AbortSignal.timeout(timeoutMs || 30000), // 普通聊天 30s 快速失败；AI 出卷分节由 /chat-task 传 120000
      headers: { 'Authorization': 'Bearer ' + API_KEY, 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
  } catch (netErr) {
    // 网络层失败也尝试下一个模型
    tried.push(model);
    return chatQwen(messages, tried, maxTokens, timeoutMs);
  }
  const ct = r.headers.get('content-type') || '';
  // 流式：server-sent-events；非流式（个别模型不支持 stream）：普通 JSON
  if (ct.includes('text/event-stream') || ct.includes('stream')) {
    const out = await consumeStream(r, model);
    if (!out.sawChunk) {
      // 流式但一点内容都没收到，视为该模型异常 → 试下一个
      tried.push(model);
      return chatQwen(messages, tried, maxTokens, timeoutMs);
    }
    return out;
  }
  const j = await r.json().catch(() => ({}));
  if (j.error) {
    const code = j.error.code || (j.error.type) || '';
    const msg = j.error.message || JSON.stringify(j.error);
    if (isModelFatal(code, msg)) {
      // 该模型不可用 → 试下一个
      tried.push(model);
      return chatQwen(messages, tried, maxTokens, timeoutMs);
    }
    // 非模型问题（如请求格式错误）→ 直接抛，不再重试
    throw new Error(`云端对话失败[${code}]：${msg}`);
  }
  const content = (j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content) || '';
  return { text: content.trim(), model: model, usage: j.usage || null };
}

// 解析流式 SSE 响应，逐块累积文本；出错或缺块时返回已累积内容（保证可用性优于彻底失败）
async function consumeStream(r, model){
  const reader = r.body.getReader();
  const dec = new TextDecoder('utf-8');
  let buf = '', text = '', sawChunk = false;
  let usage = null;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += dec.decode(value, { stream: true });
    // SSE 以 "\n\n" 分段，每段 "data: {...}"
    let idx;
    while ((idx = buf.indexOf('\n\n')) >= 0) {
      const raw = buf.slice(0, idx); buf = buf.slice(idx + 2);
      const lines = raw.split('\n').map(s => s.trim()).filter(Boolean);
      for (const line of lines) {
        if (!line.startsWith('data:')) continue;
        const data = line.slice(5).trim();
        if (data === '[DONE]') continue;
        try {
          const p = JSON.parse(data);
          const d = p.choices && p.choices[ 0 ] && p.choices[ 0 ].delta && p.choices[ 0 ].delta.content;
          if (d) { text += d; sawChunk = true; }
          // 计费用量：部分模型在末尾 data 行带 usage（也有放在 choices[0].usage）
          if (p.usage) usage = p.usage;
          else if (p.choices && p.choices[0] && p.choices[0].usage) usage = p.choices[0].usage;
        } catch (e) { /* 跳过无法解析的探测行 */ }
      }
    }
  }
  return { text: text.trim(), model, sawChunk, usage };
}

/* ---------- 语音直连：把孩子的原始音频直接交给 Omni 音频模型 ----------
 * messages：前端传来的完整历史（含 system prompt 作 messages[0]），全部按文字透传；
 * audioDataUri：本次录音的 data URI（data:audio/wav;base64,xxx），只挂在最后一轮 user 消息上。
 * 之所以只挂最后一轮：官方限制「一条 user 消息只能带文字 + 一种额外模态」，且历史轮次带音频会成倍吃 token。
 */
async function chatOmniAudio(messages, audioDataUri, tried) {
  tried = tried || [];
  const model = ACTIVE_AUDIO_MODELS.find(m => !tried.includes(m));
  if (!model) throw new Error('所有语音模型均不可用（可能全部下线或额度耗尽），已自动回退文字模式。');
  const msgs = (messages || []).slice();
  let lastUserIdx = -1;
  for (let i = msgs.length - 1; i >= 0; i--) { if (msgs[i].role === 'user') { lastUserIdx = i; break; } }
  if (lastUserIdx < 0) throw new Error('缺少用户消息，无法发送语音');
  const lastText = String(msgs[lastUserIdx].content || '').slice(0, 2000);
  msgs[lastUserIdx] = {
    role: 'user',
    content: [
      { type: 'input_audio', input_audio: { data: audioDataUri, format: 'wav' } },
      { type: 'text', text: (lastText ? (lastText + '\n') : '') + AUDIO_LISTEN_HINT }
    ]
  };
  const body = {
    model: model,
    messages: msgs,
    modalities: ['text'],                 // 只回文字；语音仍由免费 Edge TTS 朗读（省钱且音质统一）
    stream: true,                         // Omni 硬性要求：stream 必须为 true，否则报错
    stream_options: { include_usage: true }
  };
  let r;
  try {
    r = await fetch('https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions', {
      method: 'POST',
      signal: AbortSignal.timeout(60000), // 音频理解比纯文本慢，放宽到 60s
      headers: { 'Authorization': 'Bearer ' + API_KEY, 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
  } catch (netErr) {
    tried.push(model);
    return chatOmniAudio(messages, audioDataUri, tried);
  }
  const ct = r.headers.get('content-type') || '';
  if (ct.includes('text/event-stream') || ct.includes('stream')) {
    const out = await consumeStream(r, model);
    if (!out.sawChunk) { tried.push(model); return chatOmniAudio(messages, audioDataUri, tried); }
    return out;
  }
  const j = await r.json().catch(() => ({}));
  if (j.error) {
    const code = j.error.code || (j.error.type) || '';
    const msg = j.error.message || JSON.stringify(j.error);
    if (isModelFatal(code, msg)) { tried.push(model); return chatOmniAudio(messages, audioDataUri, tried); }
    throw new Error('语音模型调用失败[' + code + ']：' + msg);
  }
  const content = (j.choices && j.choices[0] && j.choices[0].message && j.choices[0].message.content) || '';
  return { text: String(content).trim(), model: model, usage: j.usage || null };
}

/* ---------- 整句 TTS（DashScope qwen-audio）—— 已停用（2026-10-15 家长决定） ----------
 * 前端发音链已移除 dashtts，现为纯免费：Edge(零key) → 百度(免key) → 有道(免key) → 本机音 → 逐词。
 * 停用原因：
 *   1) 该模型按 token 计费、**没有免费额度**，账户欠费后本接口直接 502 overdue-payment
 *      （实测 2026-10-15：/tts 502 overdue-payment，而 /chat 正常 → 对话与 TTS 是两套独立计费）；
 *   2) 它曾排在英文链第 2 位，Edge 一抖动就会去调它 → 既可能断音，又有意外费用风险。
 * 保留这段代码只为**明确拒绝**并说明原因，避免有人再直接调用它产生费用。
 * ⚠️ 若将来要恢复：需改前端 CLOUD_VOICES 加回 {id:'dashtts',kind:'dash'} 与 playCloud 的 dash 分支，
 *    并确保阿里云账户正常（该模型不赠送免费额度）。
 */
app.get('/tts', async (req, res) => {
  return res.status(503).json({
    error: 'tts-disabled',
    message: '云端付费 TTS（阿里云 qwen-audio）已停用：该模型按 token 计费且无免费额度。发音已改用完全免费的 Edge 在线 TTS / 百度翻译 TTS / 有道，音质与稳定性不受影响。'
  });
});

/* ---------- 免费 Edge TTS（零 key · 纯正美式 neural 音色 · 各设备一致） ----------
 * 复用 Microsoft Edge 在线 TTS（与 Edge 浏览器"大声朗读"同源），无需任何 API Key、零成本。
 * 前端"整句朗读/听"优先走此端点；华为/安卓本机 speechSynthesis 常静音，此方案用 <audio> 播放 MP3，全设备可用。
 *
 * ⚠️ 2026-10-15 重大修复（家长报"播放无声/跳句/停止不住"）：
 *   旧实现自己手搓 WebSocket 握手 + Sec-MS-GEC 签名，一度可用，但微软在 edge-tts 7.x
 *   把 GEC 升级为 **v2**（不再是单纯 SHA256(ticks+token)，而是 CS64 + 魔改 SHA-256 的复合摘要，
 *   且版本号从 "1-<chrome>" 改为 "2-<chrome>"）。旧签名因此一律被拒 → /tts-edge 返回 502 + 403，
 *   前端整条发音链只剩有道可用（于是每句白等 → 没声音却跳句 / 迟到音频乱播 / 停止拦不住）。
 *   实测：node `ws` 手搓 v1、浏览器原生 WS、多种 Sec-MS-GEC-Version 全部 403；
 *   而同一 token 的 voices/list 返回 200（证明 token 有效、时钟同步），故根因是签名算法过期。
 *   修法：**改用社区活跃维护的 node-edge-tts**（已实测出声：en-US/GB/zh-CN 多音色 OK），
 *   由它自动跟随微软的 GEC 轮换，不再自己维护签名算法。
 */
let EdgeTTSLib = null;
try { EdgeTTSLib = require('node-edge-tts'); } catch (_) {}
const EDGE_AVAILABLE = !!(EdgeTTSLib && EdgeTTSLib.EdgeTTS);
if (!EDGE_AVAILABLE) {
  console.warn('[EDGE] node-edge-tts 未安装，/tts-edge 将返回 503（请执行 npm install node-edge-tts 后重新部署）');
}
const _edgeVoiceRe = /^[a-z]{2}-[A-Z]{2}-[A-Za-z]+(Neural|Class|MultilingualNeural)$/;

// 用 node-edge-tts 合成整句，返回 mp3 Buffer
async function edgeTTS(text, voice, rate) {
  if (!EDGE_AVAILABLE) throw new Error('node-edge-tts 未安装');
  rate = rate || '-15%';   // 默认放慢 15%：孩子听英语需要更慢的语速（可通过 ?rate= 覆盖）
  const tmp = path.join(os.tmpdir(), 'jiabei_edge_' + process.pid + '_' + Date.now() + '_' + Math.random().toString(36).slice(2, 8) + '.mp3');
  try {
    const tts = new EdgeTTSLib.EdgeTTS({
      voice: voice,
      lang: String(voice).slice(0, 5),
      outputFormat: 'audio-24khz-48kbitrate-mono-mp3',
      rate: rate,
      pitch: '+0Hz',
      volume: '+0%'
    });
    await tts.ttsPromise(String(text), tmp);
    const buf = fs.readFileSync(tmp);
    return buf;
  } finally {
    try { fs.unlinkSync(tmp); } catch (_) {}   // 无论成败都清临时文件，避免 /tmp 堆积
  }
}

/* ---------- 免费 TTS 代理（百度 / 有道）—— 修「浏览器直连第三方 TTS 全部失效」 ----------
 * ⚠️ 2026-10-26 家长报「平板上完全没声音，一句一句跳很快」，实测根因：
 *
 *  ① **百度 TTS 遇第三方 Referer 返回 0 字节**（静默失败）
 *     实测（同一 URL 只改 Referer）：
 *       Referer=https://jiabeitai.app.workbuddy.host/ → 0 字节 / text/html  ❌
 *       Referer=http://localhost/                    → 0 字节 / text/html  ❌
 *       Referer=https://fanyi.baidu.com/              → 4536 字节 / audio/mpeg ✓
 *       不带 Referer                                  → 4644 字节 / audio/mpeg ✓
 *     百度只认**自家 Referer 或空 Referer**。而前端用 `<audio src>` 直连第三方，
 *     浏览器按 strict-origin-when-cross-origin **必然带 Referer** → 浏览器里必挂。
 *     → 24 个真实场景句实测：百度 **0/24** 全废。
 *
 *  ② **有道整句 TTS 不稳**：长句随机 500 `{"msg":"returned null audio"}`（分词失败，
 *     与 UA 无关，type=1/2/3 全试过）→ 24 句实测仅 **5/24**；单词级则一直正常。
 *
 * 修法：**前端不再直连第三方，改由后端代理**。Node 的 fetch 默认**不发 Referer**
 *      （实测百度整句 7668 字节正常、超长句 21276 字节正常）→ 这条路彻底通了。
 * 设计：
 *   - 主力 = 百度（整句可靠，中文必须 lan=zh）
 *   - 备选 = 有道**逐词**拼接（单词级稳定；整句不可靠故不用）
 *   - 两者都失败 → 404/502，前端自动切下一个音源
 *   - 全部免费、零 key。
 */
const _ttsFreeRate = new Map(); // ip -> [timestamps]
function ttsFreeRateOk(ip) {
  const now = Date.now();
  const arr = (_ttsFreeRate.get(ip) || []).filter(t => now - t < 60000);
  if (arr.length >= 120) { _ttsFreeRate.set(ip, arr); return false; }   // 比 edge 宽松（兜底链路请求更多）
  arr.push(now); _ttsFreeRate.set(ip, arr); return true;
}
// 文本清洗：与前端 sanitizeTTS 同口径（去掉会让有道 500 的标点）
function sanitizeTTS(t) {
  if (!t) return '';
  return String(t)
    .replace(/[,\;:\(\)\[\]\{\}<>]/g, ' ')
    .replace(/[，；：（）《》、]/g, ' ')
    .replace(/["“”‘’「」『』]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}
// 判断是否含中文（决定百度 lan=zh / 有道中文单字）
function hasCJK(t) {
  return /[\u3400-\u9fff\u3040-\u30ff\uac00-\ud7af]/.test(String(t || ''));
}
// 从第三方取音频：严格校验「必须是真 mp3」，避免把 0 字节 / HTML / JSON 当成音频返回
async function fetchAudioBuffer(url, timeoutMs) {
  const r = await fetch(url, { signal: AbortSignal.timeout(timeoutMs || 12000) });
  const ct = String(r.headers.get('content-type') || '');
  const buf = Buffer.from(await r.arrayBuffer());
  if (!r.ok) throw new Error('http ' + r.status);
  if (!/audio|mpeg|mp3|octet-stream/i.test(ct)) {
    // 有道失败时返回 application/json（{"msg":"returned null audio"}），百度 Referer 不对时返回 text/html
    const preview = buf.subarray(0, 120).toString('utf8').replace(/\s+/g, ' ').slice(0, 80);
    throw new Error('not-audio(' + ct.split(';')[0] + (preview ? ':' + preview : '') + ')');
  }
  if (!buf.length) throw new Error('empty-audio');
  // mp3 魔数校验：ID3 标签 或 MPEG 帧同步头（0xFF Ex/Fx）
  const isID3 = buf.length > 3 && buf[0] === 0x49 && buf[1] === 0x44 && buf[2] === 0x33;
  const isFrame = buf.length > 1 && buf[0] === 0xff && (buf[1] & 0xe0) === 0xe0;
  if (!isID3 && !isFrame) throw new Error('not-mp3');
  return buf;
}
// 有道逐词：单词级稳定（整句不可靠）→ 依次取词并用 200ms 静音间隔拼接
async function youdaoByWords(text) {
  const words = sanitizeTTS(text).split(/\s+/).filter(Boolean);
  if (!words.length) throw new Error('no-words');
  if (words.length > 60) throw new Error('too-many-words');
  const gap = Buffer.alloc(22050 / 5);   // ≈200ms 静音（16bit mono 22.05kHz）
  const parts = [];
  for (let i = 0; i < words.length; i++) {
    const buf = await fetchAudioBuffer('https://dict.youdao.com/dictvoice?audio=' + encodeURIComponent(words[i]) + '&type=2', 9000);
    if (i > 0) parts.push(gap);
    parts.push(buf);
  }
  return Buffer.concat(parts);
}
app.get('/tts-free', async (req, res) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '');
  if (!ttsFreeRateOk(ip)) return res.status(429).json({ error: 'rate-limited', message: '请求过于频繁，请稍后再试' });
  const kind = String(req.query.kind || 'baidu').toLowerCase();
  const text = sanitizeTTS(String(req.query.text || '')).slice(0, 300);
  if (!text) return res.status(400).json({ error: 'empty', message: '文本为空' });

  // 缓存：同一句话重复朗读（连播/跟读/循环）很常见 → 命中即返回，省下游也稳
  const cacheKey = 'ttsfree:' + kind + ':' + (hasCJK(text) ? 'zh' : 'en') + ':' + text;
  const cached = freeCacheGet(cacheKey);
  if (cached) {
    res.set('Content-Type', 'audio/mpeg');
    res.set('Cache-Control', 'public, max-age=86400');
    res.set('X-TTS-Source', kind + '-cached');
    return res.send(cached);
  }

  let buf = null, used = kind;
  try {
    if (kind === 'youdao') {
      // 有道整句不可靠 → 直接走逐词
      buf = await youdaoByWords(text);
    } else {
      // 百度主力：Node fetch 不发 Referer → 百度正常工作
      const lan = hasCJK(text) ? 'zh' : 'en';
      buf = await fetchAudioBuffer('https://fanyi.baidu.com/gettts?lan=' + lan + '&text=' + encodeURIComponent(text) + '&spd=5&source=web', 12000);
    }
  } catch (e) {
    // 百度失败 → 兜底有道逐词（单词级稳定）
    if (kind !== 'youdao') {
      try {
        buf = await youdaoByWords(text);
        used = 'youdao-words';
      } catch (e2) {
        return res.status(502).json({ error: 'tts-free-failed', message: (e && e.message || String(e)) + ' | ' + (e2 && e2.message || String(e2)) });
      }
    } else {
      return res.status(502).json({ error: 'tts-free-failed', message: e && e.message || String(e) });
    }
  }
  if (!buf || !buf.length) return res.status(502).json({ error: 'tts-free-empty', message: '未取到音频' });
  try { freeCacheSet(cacheKey, buf); } catch (_) {}
  res.set('Content-Type', 'audio/mpeg');
  res.set('Cache-Control', 'public, max-age=86400');
  res.set('X-TTS-Source', used);
  try { recordCall('免费 TTS 代理(' + used + ')'); } catch (_) {}
  return res.send(buf);
});

/* 免费 Edge TTS 端点（零 key）。前端整句朗读/听优先调用此端点。
 * 2026-10-27 实测定论：微软对数据中心出口 IP 全面风控 —— Render 美西/新加坡、Cloudflare Workers
 * 全部握手被拒（HTTP 200 非 101），仅家庭宽带 IP 能过。node-edge-tts 在 Render 上 100% 失败。
 * 保留本端点：本地开发可用 + 微软若解除风控可自动恢复；前端失败后自动降级 /tts-free（百度）。
 * CF Worker 中转已验证同样被风控 → 默认关闭；若要启用设 env CF_TTS_URL=https://xxx.workers.dev */
const CF_TTS_URL = String(process.env.CF_TTS_URL || '').replace(/\/+$/, '');
const _edgeRate = new Map(); // ip -> [timestamps]
function edgeRateOk(ip) {
  const now = Date.now();
  const arr = (_edgeRate.get(ip) || []).filter(t => now - t < 60000);
  if (arr.length >= 60) { _edgeRate.set(ip, arr); return false; }
  arr.push(now); _edgeRate.set(ip, arr); return true;
}
app.get('/tts-edge', async (req, res) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '');
  if (!edgeRateOk(ip)) return res.status(429).json({ error: 'rate-limited', message: '请求过于频繁，请稍后再试' });
  const text = String(req.query.text || '').slice(0, 500).trim();
  if (!text) return res.status(400).json({ error: 'empty', message: '文本为空' });
  let voice = String(req.query.voice || 'en-US-AriaNeural').slice(0, 40).trim();
  if (!_edgeVoiceRe.test(voice)) voice = 'en-US-AriaNeural';
  let rate = String(req.query.rate || '-15%').slice(0, 8).trim();
  if (!/^[+-]?\d{1,2}%$/.test(rate)) rate = '-15%';   // 儿童学习默认放慢 15%；允许 +10% / 10% / -8% 三种写法

  // 缓存：同一句连播/跟读/循环很常见 → 命中直接返回（与 /tts-free 同一套缓存）
  const cacheKey = 'ttsedge:' + voice + ':' + rate + ':' + text;
  const cached = freeCacheGet(cacheKey);
  if (cached) {
    res.set('Content-Type', 'audio/mpeg');
    res.set('Cache-Control', 'public, max-age=86400');
    res.set('X-TTS-Source', 'edge-cf-cached');
    return res.send(cached);
  }

  // ① 首选：Cloudflare Worker 中转的 Edge TTS（仅当显式配置 CF_TTS_URL 时启用；2026-10-27 实测微软同样风控 CF 出口，默认关）
  let cfErr = '';
  if (CF_TTS_URL) {
    try {
      const url = CF_TTS_URL + '/tts?text=' + encodeURIComponent(text) + '&voice=' + encodeURIComponent(voice) + '&rate=' + encodeURIComponent(rate);
      const buf = await fetchAudioBuffer(url, 20000);
      freeCacheSet(cacheKey, buf);
      res.set('Content-Type', 'audio/mpeg');
      res.set('Cache-Control', 'public, max-age=86400');
      res.set('X-TTS-Source', 'edge-cf');
      try { recordCall('Edge TTS(CF)'); } catch (_) {}
      return res.send(buf);
    } catch (e) {
      cfErr = (e && e.message) || String(e);
      console.log('[tts-edge] CF worker failed:', cfErr);
    }
  }

  // ② 回落：本地 node-edge-tts（微软若解除对 Render 的风控可自动恢复）
  if (!EDGE_AVAILABLE) return res.status(502).json({ error: 'edge-failed', message: 'CF Worker 与 node-edge-tts 均不可用（后者未安装）' });
  try {
    const buf = await edgeTTS(text, voice, rate);
    if (!buf || !buf.length) return res.status(502).json({ error: 'edge-empty', message: 'Edge TTS 未返回音频' });
    freeCacheSet(cacheKey, buf);
    res.set('Content-Type', 'audio/mpeg');
    res.set('Cache-Control', 'public, max-age=86400');
    res.set('X-TTS-Source', 'edge-local');
    // 记账：Edge 是免费服务（无 token 概念），但家长要能看到"到底用了多少次"→ 只记 calls
    try { recordCall('Edge TTS'); } catch (_) {}
    return res.send(buf);
  } catch (e) {
    res.status(502).json({ error: 'edge-failed', message: (e.message || String(e)) + (cfErr ? ' | cf: ' + cfErr : '') });
  }
});

/* ---------- 模型池用量统计（叠加免费额度看板） ----------
 * 百炼免费额度按模型各自发放，后端薄代理按 CHAT_MODELS 顺序自动降级。
 * 这里累计每个模型当月已用 tokens，并落盘 usage.json（Render 重启会重置到部署快照，但至少展示实时累计）。
 * 同时记录每轮练习计数，供「预计还能练几天」估算。
 */
const USAGE_FILE = path.join(__dirname, 'usage.json');
let usageCache = null; // { monthKey, perModel:{ [model]:{prompt, completion, total, calls} }, rounds }
function loadUsage(){
  if (usageCache) return usageCache;
  try { usageCache = JSON.parse(fs.readFileSync(USAGE_FILE, 'utf-8')); }
  catch (_) { usageCache = null; }
  const mk = new Date().toISOString().slice(0, 7); // YYYY-MM
  if (!usageCache || usageCache.monthKey !== mk) {
    usageCache = { monthKey: mk, perModel: {}, rounds: 0 };
  }
  return usageCache;
}
function saveUsage(){
  try { fs.writeFileSync(USAGE_FILE, JSON.stringify(usageCache), 'utf-8'); } catch (_) {}
}
function recordUsage(model, usage, rounded){
  const u = loadUsage();
  const m = u.perModel[model] || { prompt: 0, completion: 0, total: 0, calls: 0 };
  const p = (usage && (usage.prompt_tokens || usage.input_tokens)) || 0;
  const c = (usage && (usage.completion_tokens || usage.output_tokens)) || 0;
  const t = (usage && usage.total_tokens) || (p + c);
  m.prompt += Number(p) || 0;
  m.completion += Number(c) || 0;
  m.total += Number(t) || 0;
  m.calls += 1;
  u.perModel[model] = m;
  if (rounded) u.rounds += 1; // 仅在有真实对话轮次时计数
  saveUsage();
}
// 只记调用次数、不记 tokens：给 Edge TTS / 百度 TTS 这类**完全免费、没有 token 概念**的服务用。
// 之前它们从不记账→ 用量面板里那几行永远是 0，家长看不出"到底有没有在用"（2026-10-15 家长反馈）。
function recordCall(model){
  const u = loadUsage();
  const m = u.perModel[model] || { prompt: 0, completion: 0, total: 0, calls: 0 };
  m.calls += 1;
  u.perModel[model] = m;
  saveUsage();
}

/* ---------- AI 口语陪练：对话端点 ---------- */
app.post('/chat', express.json({ limit: '60kb' }), async (req, res) => {
  // 无 key 时直接告知，避免前端静默失败
  if (!API_KEY) return res.status(400).json({ error: 'no-key', message: '未配置 API_KEY，无法使用 AI 聊天（请在 .env 配置 DashScope key）' });
  // messages：前端传入完整多轮对话（含 system prompt 作 messages[0]），后端只透传给模型。
  // 这样 prompt 的迭代/调参完全在前端控制，后端保持薄代理。
  const messages = Array.isArray(req.body && req.body.messages) ? req.body.messages : [];
  if (!messages.length) return res.status(400).json({ error: 'empty', message: 'messages 为空' });
  // 轻量把关：限制角色与条数，避免异常输入
  // ⚠️ 2026-11-04 修复：system 消息放宽到 8000 字符 —— 场景对话「AI 拓展」的 system prompt
  //   （基础人设 ~1.8k + 场景拓展规则 ~1.8k）合并后约 3.6k，此前被一刀切截到 2000，
  //   「场景/角色/任务/允许聊的方向」整段被切掉 → AI 在问路场景里说"long time no see"完全不跟场景。
  //   user/assistant 仍保持 2000（防异常输入的目的不变；孩子说话远短于此）。
  const clean = messages.slice(-40).map(m => ({
    role: (m.role === 'system' || m.role === 'user' || m.role === 'assistant') ? m.role : 'user',
    content: String(m.content || '').slice(0, m.role === 'system' ? 8000 : 2000)
  })).filter(m => m.content);
  if (!clean.length) return res.status(400).json({ error: 'empty', message: '有效消息为空' });
  try {
    const out = await chatQwen(clean);
    if (!out || !out.text) return res.status(502).json({ error: 'empty-reply', message: 'AI 未返回内容，请重试' });
    try { recordUsage(out.model, out.usage, true); } catch (_) {}
    res.json({ ok: true,  reply: out.text, model: out.model });
  } catch (e) {
    res.status(502).json({ error: 'chat-failed', message: e.message || String(e) });
  }
});

/* ---------- AI 出卷：异步 /chat 任务（绕开 Render 25–30s 同步代理超时）----------
 * 与 /chat 参数完全相同，但立刻返回 taskId；前端轮询 /chat-task/status/:id 取结果。
 * 生成整份综合卷可能 30–90 秒，同步接口会被 Render 掐断，故必须异步。
 */
app.post('/chat-task', express.json({ limit: '200kb' }), (req, res) => {
  if (!API_KEY) return res.status(400).json({ error: 'no-key', message: '未配置 API_KEY，无法使用 AI 出卷（请在 .env 配置 DashScope key）' });
  const messages = Array.isArray(req.body && req.body.messages) ? req.body.messages : [];
  if (!messages.length) return res.status(400).json({ error: 'empty', message: 'messages 为空' });
  const clean = messages.slice(-40).map(m => ({
    role: (m.role === 'system' || m.role === 'user' || m.role === 'assistant') ? m.role : 'user',
    content: String(m.content || '').slice(0, 4000)
  })).filter(m => m.content);
  if (!clean.length) return res.status(400).json({ error: 'empty', message: '有效消息为空' });
  const id = newTask();
  (async () => {
    try {
      const out = await chatQwen(clean, [], 4000, 120000); // AI 出卷分节输出大（4篇阅读/15空完形/双作文），30s 不够
      if (!out || !out.text) {
        finishTask(id, { status: 'error', error: 'AI 未返回内容，请重试' });
        return;
      }
      try { recordUsage(out.model, out.usage, true); } catch (_) {}
      finishTask(id, { status: 'done', reply: out.text, model: out.model });
    } catch (e) {
      finishTask(id, { status: 'error', error: e.message || String(e) });
    }
  })();
  res.status(202).json({ taskId: id, status: 'processing' });
});

app.get('/chat-task/status/:id', (req, res) => {
  const t = tasks.get(req.params.id);
  if (!t) return res.status(404).json({ error: '任务不存在或已过期，请重试' });
  if (t.status === 'processing' && Date.now() - t.startedAt > 300000) {
    tasks.delete(req.params.id);
    return res.status(408).json({ error: 'AI 出卷超时（模型响应过慢），请稍后重试' });
  }
  consumeTask(req.params.id);
  res.json(t);
});

/* ---------- 语音直连端点：孩子的原始音频 + 多轮 messages → Omni 音频模型 ----------
 * 与 /chat 的区别：/chat 只收文字（孩子的语音早已被 ASR 转成文字，模型听不到声音）；
 * /chat-audio 把「这一轮的原始音频」一并交给音频大模型，模型真正听到孩子的发音后再回应。
 * 前端策略是双路并行：ASR 照跑（用于显示孩子原话气泡 + 历史上下文），音频同时发这里；
 * 本端点一旦失败（额度耗尽/模型下线/网络），前端自动回退 /chat 文字链路，聊天不中断。
 */
app.post('/chat-audio', upload.single('audio'), async (req, res) => {
  if (!API_KEY) return res.status(400).json({ error: 'no-key', message: '未配置 API_KEY，无法使用语音直连（请在 .env 配置 DashScope key）' });
  if (!req.file || !req.file.buffer || !req.file.buffer.length) return res.status(400).json({ error: 'no-audio', message: '未收到音频' });
  if (req.file.buffer.length > 10 * 1024 * 1024) return res.status(413).json({ error: 'too-large', message: '音频过大（>10MB），请说短一点' });
  let messages = [];
  try { messages = JSON.parse(req.body.messages || '[]'); } catch (_) { messages = []; }
  if (!Array.isArray(messages) || !messages.length) return res.status(400).json({ error: 'empty', message: 'messages 为空' });
  // 轻量把关：限制角色、条数与长度（与 /chat 保持一致；system 放宽到 8000，理由见 /chat 注释）
  const clean = messages.slice(-24).map(m => ({
    role: (m.role === 'system' || m.role === 'user' || m.role === 'assistant') ? m.role : 'user',
    content: String(m.content || '').slice(0, m.role === 'system' ? 8000 : 2000)
  })).filter(m => m.content);
  if (!clean.length) return res.status(400).json({ error: 'empty', message: '有效消息为空' });
  const dataUri = 'data:audio/wav;base64,' + req.file.buffer.toString('base64');
  try {
    const out = await chatOmniAudio(clean, dataUri);
    if (!out || !out.text) return res.status(502).json({ error: 'empty-reply', message: 'AI 未返回内容，请重试' });
    try { recordUsage(out.model, out.usage, true); } catch (_) {}
    res.json({ ok: true, reply: out.text, model: out.model });
  } catch (e) {
    // 明确的失败码：前端据此自动回退到「ASR 文字 → /chat」链路
    res.status(502).json({ error: 'audio-chat-failed', message: e.message || String(e) });
  }
});

/* ---------- 同学连线 · M3：AI 私教旁听 + 对话小报告 ----------
 * /connect-coach：根据房间内已收集的对话实录，让 AI 私教生成一句简短中文点评/纠正，
 *   并广播给房间所有人（含请求者之外的其他成员），实现“旁听中适时点拨”。
 * /connect-report：根据对话实录生成一份可打印的 HTML 小报告（概况+实录+点评+复习词句+给家长的话）。
 * 两者均复用 chatQwen（免费 qwen 模型池），失败 gracefully 返回友好文本，不抛 500。
 */
function roomByCode(code){
  if(typeof code!=='string') return null;
  const c = code.trim().toUpperCase();
  return (typeof signalRooms!=='undefined' && signalRooms.get(c)) || null;
}
app.post('/connect-coach', express.json({ limit: '32kb' }), async (req, res) => {
  try {
    const body = req.body || {};
    const lines = Array.isArray(body.transcript) ? body.transcript.slice(-40) : [];
    if (!lines.length) return res.json({ text: '先聊几句，我再帮你点评哦～' });
    const convo = lines.map(l => ((l.name ? (l.name + '：') : '')) + (l.text || '')).join('\n');
    const sys = '你是「Jiabei 顶级英语口语私教」，正在用中文旁听两个中国小学生的英语对话。'
      + '请根据下面这段对话实录，给出一句简短、温暖、鼓励性的点评或纠正：①若发现明显错误，用温和方式指出并给正确说法；'
      + '②若对话顺畅，就鼓励并抛一个能延续对话的小问题；③控制在 50 字以内；④全程用中文，可夹少量英文例子。'
      + '只输出这一句话，不要解释、不要加引号。';
    const r = await chatQwen([{ role:'system', content: sys }, { role:'user', content: '对话实录：\n' + convo }]);
    const text = ((r && r.text) ? r.text : '').trim() || '说得不错，继续加油！';
    const rm = roomByCode(body.room);
    if (rm) signalBroadcast(rm, { type:'coach', name:'Jiabei 私教', text }, body.from || null);
    res.json({ text });
  } catch (e) {
    res.status(200).json({ text: '私教暂时走神了，稍后再点「私教点评」试试～' });
  }
});
app.post('/connect-report', express.json({ limit: '48kb' }), async (req, res) => {
  try {
    const body = req.body || {};
    const lines = Array.isArray(body.transcript) ? body.transcript.slice(-80) : [];
    const names = (Array.isArray(body.participants) && body.participants.length) ? body.participants.join('、') : '小朋友';
    const dur = Math.max(0, Math.round(Number(body.durationSec) || 0));
    const convo = lines.length ? lines.map(l => ((l.name ? (l.name + '：') : '')) + (l.text || '')).join('\n')
                                : '（本次没有识别到对话内容）';
    const sys = '你是「Jiabei 顶级英语口语私教」，请根据下面两个中国小学生的英语对话实录，生成一份面向孩子的「对话小报告」（用于家长查看和孩子回顾）。'
      + '请用简洁的中文、清晰的版式（用 <h2>/<h3>/<ul>/<li>/<p> 等普通 HTML 标签，不要写内联 style 以外的复杂样式；标题字号不要过大、段落紧凑，适配手机弹窗查看），包含：'
      + '1.对话概况：参与者、时长、大约几轮。2.对话实录：按发言者列出（<ul><li><b>名字：</b>内容</li></ul>）。'
      + '3.私教点评：孩子说得好的地方（鼓励为主），以及 1-3 条可改进的小建议。'
      + '4.值得复习的词句：列出 3-5 个对话里出现、值得巩固的英文单词/短语及中文意思。'
      + '5.给家长的话：一句如何陪孩子练习的建议。全程用中文，语气亲切、积极、具体。只输出 HTML 片段（不要写「对话小报告」这个总标题，前端已经显示；直接从「1. 对话概况」开始，不要 <html>/<body>）。';
    const user = '参与者：' + names + '\n时长（秒）：' + dur + '\n对话实录：\n' + convo;
    const r = await chatQwen([{ role:'system', content: sys }, { role:'user', content: user }]);
    const html = ((r && r.text) ? r.text : '').trim() || '<h2>对话小报告</h2><p>本次没有识别到对话内容，下次记得打开「实时字幕」再聊哦～</p>';
    res.json({ html });
  } catch (e) {
    res.status(200).json({ html: '<h2>对话小报告</h2><p>生成报告时出了点小问题，请稍后重试。</p>' });
  }
});

/* 用量看板：各模型本月已用 tokens、状态、预计还能练几天 */
app.get('/chat-usage', (req, res) => {
  const u = loadUsage();
  // 单模型免费额度保守估算（百炼 flash 系列通常每月数百万 tokens，这里取保守 1,000,000；
  // 注意：免费额度的总量/剩余只能登录百炼控制台查看，无公开 API，此处为本地估算）
  const FREE_PER_MODEL = Number(process.env.CHAT_FREE_QUOTA) || 1000000;
  const dayOfMonth = new Date().getDate();
  const daysLeft = Math.max(1, new Date(new Date().getFullYear(), new Date().getMonth() + 1, 0).getDate() - dayOfMonth + 1);
  const models = ACTIVE_CHAT_MODELS.map(m => {
    const s = u.perModel[m] || { prompt: 0, completion: 0, total: 0, calls: 0 };
    const used = s.total || 0;
    const remain = Math.max(0, FREE_PER_MODEL - used);
    // 按近况估算每天消耗：若有数据，用（已用/已过天数）做保守线性外推；否则给兜底预估
    let perDay = 0;
    if (s.total > 0 && dayOfMonth > 0) perDay = s.total / dayOfMonth;
    const canDays = perDay > 0 ? Math.floor(remain / perDay) : 9999;
    return {
      model: m,
      used: used,
      remain: remain,
      calls: s.calls || 0,
      status: used >= FREE_PER_MODEL ? 'exhausted' : 'ok',
      canDays: canDays > 365 ? '>1年' : (canDays + ' 天')
    };
  });
  // 全模型清单：工作台用到的每个模型（用途/模型/提供商/免费说明/本月调用/生命周期），供「设置→模型池」展示
  const per = u.perModel || {};
  const lcOf = m => {
    const lc = MODEL_LIFECYCLE[m] || {};
    return { status: lc.status || 'stable', note: lc.note || '' };
  };
  const mk = (purpose, model, provider, note, callsKey, extra) => ({
    purpose, model, provider, free: true, note, lifecycle: lcOf(model),
    calls: (callsKey ? ((per[callsKey] || {}).calls || 0) : 0),
    used: (callsKey ? ((per[callsKey] || {}).total || 0) : 0),
    ...(extra || {})
  });
  const all = [
    mk('拍照识别（OCR 视觉）', VISION_PROVIDER === 'doubao' ? (ARK_ENDPOINT || 'doubao') : VISION_MODEL,
       VISION_PROVIDER === 'doubao' ? '火山方舟' : '阿里云百炼', '百炼免费额度内（以控制台为准）', VISION_MODEL),
    mk('语音识别（批量录音）', ASR_MODEL, '阿里云百炼', '批量兜底路径；已确认 paraformer-v2 在架可用', ASR_MODEL),
    mk('语音识别（实时边说边出字）', 'paraformer-realtime-v2', '阿里云百炼', '实时模型免费额度内（以控制台为准）', null),
    ...ACTIVE_CHAT_MODELS.map(m => {
      const s = u.perModel[m] || {};
      const used = s.total || 0;
      const remain = Math.max(0, FREE_PER_MODEL - used);
      let perDay = 0;
      if (s.total > 0 && dayOfMonth > 0) perDay = s.total / dayOfMonth;
      const canDays = perDay > 0 ? Math.floor(remain / perDay) : 9999;
      return mk('AI 对话陪练（自动降级池）', m, '阿里云百炼', 'flash 系列免费额度，自动切换（以控制台为准）', m, {
        remain, status: used >= FREE_PER_MODEL ? 'exhausted' : 'ok',
        canDays: canDays > 365 ? '>1年' : (canDays + ' 天')
      });
    }),
    ...ACTIVE_AUDIO_MODELS.map(m => {
      const s = u.perModel[m] || {};
      const used = s.total || 0;
      const remain = Math.max(0, FREE_PER_MODEL - used);
      let perDay = 0;
      if (s.total > 0 && dayOfMonth > 0) perDay = s.total / dayOfMonth;
      const canDays = perDay > 0 ? Math.floor(remain / perDay) : 9999;
      return mk('语音直连（AI 直接听声音）', m, '阿里云百炼', '音频大模型免费额度，自动切换（以控制台为准）', m, {
        remain, status: used >= FREE_PER_MODEL ? 'exhausted' : 'ok',
        canDays: canDays > 365 ? '>1年' : (canDays + ' 天')
      });
    }),
    // ⚠️ 付费 TTS（qwen-audio）已于 2026-10-15 停用，故不再出现在用量看板里 —— 发音全走免费 Edge。
    mk('语音合成（纯正美音）', 'Edge TTS', '微软免费接口', '完全免费，无额度限制', 'Edge TTS')
  ];
  // ---------- 家长视角的简化清单（2026-10-15 家长反馈「每个模型用多少看不出来」后新增） ----------
  // 家长不需要看 6 个模型代号 + tokens；他要的是三件事：①这个功能用了多少次 ②会不会扣钱 ③还够用多久。
  // 所以：①把「对话池/语音直连池」的多模型**合并成一行**（自动切换，本质是同一笔额度）
  //      ②每个功能显式标 `free:true/false`（是否可能产生费用）  ③顶栏给一句结论"现在要不要付钱"。
  const sumOf = (arr) => arr.reduce((a, m) => a + ((u.perModel[m] || {}).total || 0), 0);
  const callsOf = (arr) => arr.reduce((a, m) => a + ((u.perModel[m] || {}).calls || 0), 0);
  const simple = [];
  {
    const chatCalls = callsOf(ACTIVE_CHAT_MODELS);
    const chatUsed = sumOf(ACTIVE_CHAT_MODELS);
    simple.push({
      feature: 'AI 对话陪练', desc: '开口说里的 AI 陪练对话',
      calls: chatCalls, used: chatUsed, free: true,
      remain: Math.max(0, FREE_PER_MODEL - chatUsed),
      canDays: chatUsed > 0 && dayOfMonth > 0
        ? Math.max(0, Math.floor((FREE_PER_MODEL - chatUsed) / (chatUsed / dayOfMonth)))
        : null,
      willCharge: false, note: '免费额度内，用完前不会扣费'
    });
    const audioCalls = callsOf(ACTIVE_AUDIO_MODELS);
    const audioUsed = sumOf(ACTIVE_AUDIO_MODELS);
    simple.push({
      feature: '语音直连', desc: 'AI 直接听孩子发音并回应',
      calls: audioCalls, used: audioUsed, free: true,
      remain: Math.max(0, FREE_PER_MODEL - audioUsed),
      canDays: audioUsed > 0 && dayOfMonth > 0
        ? Math.max(0, Math.floor((FREE_PER_MODEL - audioUsed) / (audioUsed / dayOfMonth)))
        : null,
      willCharge: false, note: '免费额度内，用完前不会扣费'
    });
    const ocrCalls = (u.perModel[VISION_MODEL] || {}).calls || 0;
    const asrCalls = (u.perModel[ASR_MODEL] || {}).calls || 0;
    const rtCalls = (u.perModel['paraformer-realtime-v2'] || {}).calls || 0;
    simple.push({ feature: '拍照识别', desc: '拍单词页/课本自动出题', calls: ocrCalls, used: 0, free: true, willCharge: false, note: '免费额度内，用完前不会扣费' });
    simple.push({ feature: '语音识别', desc: '录音跟读与开口说的识别', calls: asrCalls + rtCalls, used: 0, free: true, willCharge: false, note: '免费额度内，用完前不会扣费' });
    const edgeCalls = (u.perModel['Edge TTS'] || {}).calls || 0;
    simple.push({ feature: '朗读发音', desc: '所有听/跟读的声音', calls: edgeCalls, used: 0, free: true, willCharge: false, note: '完全免费（微软+百度，不限量）' });
  }
  res.json({
    month: u.monthKey,
    rounds: u.rounds || 0,
    freePerModel: FREE_PER_MODEL,
    models: models,
    all: all,
    simple: simple,
    // 顶栏结论：只要没有任何一项 willCharge，就是"现在不会扣钱"
    allFree: simple.every(s => !s.willCharge),
    consoleUrl: 'https://bailian.console.aliyun.com/',
    note: '免费额度的真实总量/剩余只能在百炼控制台查看（无公开 API），表中「剩余/还能练」为本地累计+保守估算；已下线或即将下线的模型已从调用池剔除。'
  });
});

app.get('/', (req, res) => {
  const hasKey = !!API_KEY;
  res.type('html').send(`<!doctype html><html lang="zh"><head><meta charset="utf-8"><title>加贝后端自检</title>
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <style>body{font-family:system-ui;max-width:640px;margin:40px auto;padding:0 16px;color:#234}
  h1{font-size:20px}.ok{color:#1a9e5f;font-weight:700}.no{color:#e35d6b;font-weight:700}
  code{background:#f1f5f2;padding:2px 6px;border-radius:4px}.card{border:1px solid #e3e9e5;border-radius:10px;padding:14px 16px;margin:12px 0}</style></head>
  <body><h1>加贝英语台 · 后端自检</h1>
  <div class="card">
    <p>API Key：${hasKey ? '<span class="ok">已配置</span>' : '<span class="no">未配置（OCR 走本地 Tesseract 兜底，ASR 需走浏览器）</span>'}</p>
    <p>视觉服务商：<code>${VISION_PROVIDER}</code>　语音服务商：<code>${ASR_PROVIDER}</code></p>
    <p>接口：<code>POST /ocr</code>（照片→4字段）　<code>POST /asr</code>（录音→文本）　<code>GET /tts-edge</code>（免费 Edge 整句发音）</p>
    <p>状态：<span class="ok">服务正常</span></p>
  </div>
  <p class="muted">把本地址（含端口）填到「加贝英语台 → 设置 → 云端服务地址」即可。本服务已托管在云端，手机直接访问，无需内网穿透。</p>
  </body></html>`);
});

// 兜底错误中间件：任何未处理异常都返回 JSON，避免进程崩溃导致 502
app.use((err, req, res, next) => {
  console.error('[CRASH] EXPRESS_ERROR:', err && err.stack || err);
  if (!res.headersSent) res.status(500).json({ error: err && err.message || String(err) });
});

/* ---------- 实时语音识别 WebSocket 代理（paraformer-realtime-v2） ----------
 * 浏览器无法直接带 Authorization 头连 DashScope，且 API Key 不能进前端，
 * 故本服务在 /asr-realtime 做透明转发：前端连本服务，本服务带 Bearer 头连 DashScope。
 * 前端负责组装协议（run-task / 二进制 PCM / finish-task），本服务只透传字节。
 */
const server = http.createServer(app);
let asrWss = null, signalWss = null;
if (WS_AVAILABLE) {
  // 每条客户端连接对应一条“浏览器→本服务→DashScope”的透传隧道。
  // 不用“启动预热连接池”：空闲连接易被 DashScope 静默关闭而 Node 未察觉（readyState 仍 OPEN），
  // 导致 run-task 发到死连接、永远收不到 task-started。每次新建上游连接虽多一次握手，
  // 但与“浏览器→后端”握手并行，实际延迟可接受且稳定可靠。
  asrWss = new WebSocketServer({ noServer: true });
  asrWss.on('connection', (client) => {
    console.log('[RT] 客户端已连接（workspace=' + RT_WORKSPACE + '）');
    let upstream = null, upOpen = false, pending = [];
    let upIdleAt = Date.now();     // 上游最近一次“有活干”的时刻；空闲过久即视为不可信
    let notifiedDead = false;      // 本条任务的“上游死掉”是否已通知前端，避免重复发

    // 上游最长可空闲时长：2026-09-29 实测——空闲 40s 尚可用，90s/200s 后 run-task 石沉大海
    // （DashScope 会静默关闭长时间空闲的连接，close 事件到达前 readyState 仍可能是 OPEN）。取 45s 保守回收。
    const RT_UPSTREAM_MAX_IDLE = 45000;
    function upstreamUsable(){ return !!(upstream && upOpen && upstream.readyState === WebSocket.OPEN); }
    // 关键修复：上游不可用（被静默关闭 / 空闲过久 / 尚未建立）时，必须立刻重开一条。
    // 否则控制消息只会被塞进 pending，而 pending 仅在 upstream 'open' 时冲刷——那条连接再也不会 open，
    // 于是 run-task 永远送不到 DashScope：前端表现为「正在聆听…」等 8 秒超时、提示“实时识别连接有点慢”，
    // 之后每次点「说」都识别不到声音，只能刷新页面才恢复。
    function ensureUpstream(){
      if (upstream && upstream.readyState <= WebSocket.OPEN) {
        if (upstream.readyState === WebSocket.OPEN && (Date.now() - upIdleAt) > RT_UPSTREAM_MAX_IDLE) {
          console.log('[RT] 上游已空闲 ' + Math.round((Date.now() - upIdleAt) / 1000) + 's（阈值 ' + (RT_UPSTREAM_MAX_IDLE / 1000) + 's）→ 主动回收重建');
          try { upstream._recycled = true; upstream.close(); } catch (_) {}
          upstream = null; upOpen = false;
        } else {
          upOpen = upstream.readyState === WebSocket.OPEN;
          return;
        }
      }
      openUpstream();
    }
    function toUpstream(payload){
      if (upstreamUsable()) { try { upstream.send(payload); return; } catch (_) {} }
      pending.push(payload);      // 先排队，新上游 open 后会冲刷
      ensureUpstream();
    }

    function openUpstream(){
      console.log('[RT] 正在连接上游: ' + RT_WS_URL + '  workspace=' + RT_WORKSPACE);
      const self = upstream = new WebSocket(RT_WS_URL, {
        headers: { Authorization: 'Bearer ' + API_KEY, 'user-agent': 'jiabei-backend/1.0', 'X-DashScope-WorkSpace': RT_WORKSPACE }
      });
      let gotEvent = false, watchdog = null;
      upstream.on('open', () => {
        upOpen = true; upIdleAt = Date.now(); gotEvent = false; notifiedDead = false;
        console.log('[RT] 上游(DashScope)已打开（握手成功）');
        while (pending.length) { try { self.send(pending.shift()); } catch (_) {} }
      });
      upstream.on('message', (d) => {
        gotEvent = true; upIdleAt = Date.now();   // 上游有事件回来 → 不算空闲
        if (watchdog) { clearTimeout(watchdog); watchdog = null; }
        if (client.readyState !== WebSocket.OPEN) return;
        // DashScope 控制消息可能是 binary frame（内容仍是 JSON），必须转成字符串再转发，
        // 否则浏览器按 Blob 收到后前端 JSON.parse 失败，task-started 被丢弃 → 实时识别永远连不上。
        const isBuf = Buffer.isBuffer(d);
        const text = isBuf ? d.toString('utf8') : (typeof d === 'string' ? d : (d && d.toString ? d.toString() : ''));
        let evName = null; try { const j = JSON.parse(text); evName = j && j.header && j.header.event; } catch (_) {}
        if (evName) console.log('[RT] 收到上游事件: ' + evName);
        else console.log('[RT] 上游原始消息[' + (isBuf ? 'binary' : 'text') + ']: ' + text.slice(0, 300));
        try { client.send(text); } catch (_) {}
      });
      upstream.on('close', (code, reason) => {
        if (watchdog) { clearTimeout(watchdog); watchdog = null; }
        if (upstream === self) upOpen = false;   // 只有当前这条上游才有权置位，避免旧连接的 close 打断新连接
        // code 是关键诊断：1000+空 reason=正常关闭；1008/1011=策略/服务错误；
        // 若发 run-task 后一直无事件、最后被关，多半是模型/workspace 未开通实时识别。
        console.log('[RT] 上游已关闭 code=' + code + ' reason=' + (reason && reason.toString ? reason.toString() : '(空)'));
        // 死连接主动告知：已转发 run-task 却一个事件都没回就被断开（典型＝空闲被 DashScope 静默掐断），
        // 此时回一个 task-failed，前端会立刻走“重连重试”，不必干等 8 秒连接超时。
        if (!self._recycled && self._runTaskSent && !gotEvent && !notifiedDead && client.readyState === WebSocket.OPEN) {
          notifiedDead = true;
          console.log('[RT] 上游在收到 run-task 后无任何事件即断开 → 通知前端重连');
          try { client.send(JSON.stringify({ header: { event: 'task-failed', error_code: 'UPSTREAM_CLOSED', error_message: '实时识别连接已失效，正在重连' }, payload: {} })); } catch (_) {}
        }
      });
      upstream.on('error', (e) => { console.error('[RT] 上游(DashScope)错误:', e && e.message || e); });
      upstream.on('unexpected-response', (req, res) => {
        console.error('[RT] 上游非预期响应 status=' + (res && res.statusCode) + ' —— 握手未成功，可能不是有效的实时识别地址（检查 RT_WS_URL）');
      });
      // 看门狗：run-task 转发后若 N 秒无任一上游事件，判定 DashScope 未处理该任务（握手成功但不干活）
      upstream._watchdogArm = (secs) => {
        if (watchdog) clearTimeout(watchdog);
        watchdog = setTimeout(() => {
          if (!gotEvent) console.warn('[RT][WARN] 已转发 run-task 但 ' + secs + ' 秒内未收到任何上游事件 —— DashScope 很可能未处理该任务（检查：①workspace 是否开通 paraformer-realtime-v2 实时识别；②run-task 字段；③RT_WS_URL 地址是否正确）');
        }, secs * 1000);
      };
    }
    openUpstream();

    client.on('message', (data) => {
      // 判定是否为 JSON 控制消息（run-task / finish-task）。
      // 浏览器/反向代理可能把 JSON 控制消息以 binary 帧发来（ws.send(string) 经代理后常被改写为 binary 帧），
      // 而 DashScope 要求 run-task/finish-task 必须是“文本(JSON)帧”，收到 binary 帧会静默忽略
      // （表现为：握手成功、run-task 已送达，但 0 事件、最后优雅关闭）。故此处把控制消息归一化为文本帧转发。
      let str = null;
      if (typeof data === 'string') str = data;
      else if (Buffer.isBuffer(data)) str = data.toString('utf8');
      else if (typeof ArrayBuffer !== 'undefined' && data instanceof ArrayBuffer) str = new TextDecoder('utf-8').decode(data);
      let isControl = false, action = null;
      if (str) { try { const j = JSON.parse(str); if (j && j.header) { isControl = true; action = j.header.action; } } catch (_) {} }
      if (action === 'run-task') {
        console.log('[RT] 收到客户端 run-task，转发到上游（帧: ' + (typeof data === 'string' ? 'text' : 'binary→已转文本') + '）');
        console.log('[RT] run-task 内容: ' + (str ? str.slice(0, 500) : '[空]'));
      }
      if (isControl) {
        // 关键修复①：控制消息一律以文本帧转发给 DashScope
        // 关键修复②：通过 toUpstream 转发——上游若已被静默关闭，这里会自动重开一条再发，
        //            而不是像原先那样只塞进 pending（pending 只在 upstream 'open' 时冲刷，永远等不到）。
        const out = (str != null) ? str : (typeof data === 'string' ? data : (Buffer.isBuffer(data) ? data.toString('utf8') : ''));
        toUpstream(out);
        if (action === 'run-task') {
          notifiedDead = false;                        // 新任务开始，允许重新通知“上游已死”
          if (upstream) upstream._runTaskSent = true;  // 供 close 时判断“发了任务却一个事件都没回”
          if (upstream && upstream._watchdogArm) upstream._watchdogArm(6);
        }
      } else {
        // 二进制音频帧（Int16 PCM）：原样转发，保持字节不变
        toUpstream(data);
      }
    });
    client.on('close', () => { try { if (upstream) upstream.close(); } catch (_) {} });
    client.on('error', () => {});
  });
} else {
  console.warn('[RT] /asr-realtime 未启用（ws 模块缺失）。');
}

/* ---------- 同学连线：WebRTC 信令服务（仅做握手转发，语音走 P2P 直连，服务器零带宽成本） ----------
 * 房间为临时内存态：刷新/全部离开即失效，不落库、不存储任何对话录音或文字（符合“不长期保存”原则）。
 * 支持可选口令（pwd）：固定小组房间可设口令，加入时需匹配；临时房间 pwd 为空即免口令。
 * 心跳保活：前端每 15s 发 hb，后端 45s 无活动即清理幽灵成员（断线未发 bye 的情况）。
 * pair 模式上限 2 人，group 模式上限 4 人（mesh 拓扑上限，超过需 SFU 服务器，违背“免费”原则故不支持）。
 */
const SIGNAL_MAX = 4;
const signalRooms = new Map(); // code -> { code, mode, max, pwd, createdAt, members: Map(peerId -> {ws, name, lastSeen}) }
function genRoomCode(){
  const chars='ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // 去除易混淆 0/O/1/I
  let c;
  do { c=''; for(let i=0;i<6;i++) c+=chars[Math.floor(Math.random()*chars.length)]; }
  while(signalRooms.has(c));
  return c;
}
function sendJson(ws, obj){ try{ if(ws && ws.readyState===1) ws.send(JSON.stringify(obj)); }catch(_){} }
function signalBroadcast(room, obj, exceptId){
  if(!room) return;
  room.members.forEach((m, id)=>{ if(id!==exceptId) sendJson(m.ws, obj); });
}
function leaveSignal(ws){
  const r = ws._room; if(!r) return;
  const id = ws._peerId;
  if(r.members.has(id)) r.members.delete(id);
  signalBroadcast(r, { type:'peer-left', id }, id);
  if(r.members.size===0) signalRooms.delete(r.code);
  ws._room = null;
}

if (WS_AVAILABLE) {
  signalWss = new WebSocketServer({ noServer: true });
  signalWss.on('connection', (ws) => {
    ws._peerId = crypto.randomBytes(6).toString('hex');
    ws._room = null;
    ws.on('message', (raw) => {
      let msg; try { msg = JSON.parse(raw.toString()); } catch(_){ return; }
      if(!msg || typeof msg.type !== 'string') return;
      const room = ws._room;

      if (msg.type === 'hello') {
        // hello: { room?, name?, mode?, pwd? }
        //   room 空            → 创建新房（pwd 空 = 临时房间，免口令）
        //   room 非空 && 已存在 → 加入；若房间设了 pwd 则需匹配，否则报错
        //   room 非空 && 不存在 → 仅当带了 pwd（固定小组首次有人进房）时按该 pwd 创建；否则提示房间不存在
        let code = (msg.room || '').toString().trim().toUpperCase();
        let name = (msg.name || '同学').toString().trim().slice(0, 16) || '同学';
        let mode = (msg.mode === 'group') ? 'group' : 'pair';
        const pwd = (msg.pwd || '').toString();
        let r = code ? signalRooms.get(code) : null;
        if (code && r && r.pwd && r.pwd !== pwd) {
          sendJson(ws, { type:'error', code:'pwd', msg:'口令不正确' });
          return;
        }
        if (!r) {
          if (code && !pwd) { sendJson(ws, { type:'error', msg:'房间不存在或已失效，请确认邀请码' }); return; }
          r = { code: code || genRoomCode(), mode, max: (mode==='group'?SIGNAL_MAX:2), pwd: pwd||'', createdAt: Date.now(), members: new Map() };
          signalRooms.set(r.code, r);
        }
        if (r.members.size >= r.max) { sendJson(ws, { type:'room-full', max: r.max }); return; }
        r.members.set(ws._peerId, { ws, name, lastSeen: Date.now() });
        ws._room = r;
        const peers = [];
        r.members.forEach((m, id) => { if(id !== ws._peerId) peers.push({ id, name: m.name }); });
        sendJson(ws, { type:'welcome', you: ws._peerId, room: r.code, mode: r.mode, max: r.max, peers });
        signalBroadcast(r, { type:'peer-joined', id: ws._peerId, name }, ws._peerId);
        return;
      }

      if (!room) return; // 未加入房间，丢弃后续消息
      const _mem = room.members.get(ws._peerId); if (_mem) _mem.lastSeen = Date.now(); // 心跳保活：任意消息即刷新活跃时间

      if (msg.type === 'hb') { return; } // 显式心跳：已在上面刷新过 lastSeen, 无需动作

      if (msg.type === 'offer' || msg.type === 'answer' || msg.type === 'ice') {
        const target = room.members.get(msg.to);
        if (target) sendJson(target.ws, { type: msg.type, from: ws._peerId, sdp: msg.sdp, candidate: msg.candidate });
        return;
      }
      if (msg.type === 'topic') {
        signalBroadcast(room, { type:'topic', from: ws._peerId, name: (room.members.get(ws._peerId)||{}).name, topic: String(msg.topic||'').slice(0,200) }, ws._peerId);
        return;
      }
      if (msg.type === 'subtitle') {
        signalBroadcast(room, { type:'subtitle', from: ws._peerId, name: (room.members.get(ws._peerId)||{}).name, text: String(msg.text||'').slice(0,400), final: !!msg.final }, ws._peerId);
        return;
      }
      if (msg.type === 'bye') { leaveSignal(ws); return; }
    });
    ws.on('close', () => leaveSignal(ws));
    ws.on('error', () => {});
  });

  // 心跳清理：定期踢出超过 45s 无任何活动（含心跳）的“幽灵”成员（多为断网/切后台未正常发 bye 的连接），
  // 避免其一直占着名额导致别人加不进；房间空了即删除。配合前端每 15s 一次 hb 心跳。
  setInterval(() => {
    const now = Date.now();
    signalRooms.forEach((r, code) => {
      r.members.forEach((m, id) => {
        if (now - (m.lastSeen || 0) > 45000) {
          try { m.ws.close(); } catch(_) {}
          r.members.delete(id);
          signalBroadcast(r, { type:'peer-left', id }, id);
        }
      });
      if (r.members.size === 0) signalRooms.delete(code);
    });
  }, 15000);

  console.log('[SIGNAL] 同学连线信令服务已启用，路径 /signal，pair≤2 人 / group≤' + SIGNAL_MAX + ' 人');
} else {
  console.warn('[SIGNAL] 同学连线信令未启用（ws 模块缺失）。');
}

// 统一 upgrade 路由：两个 WebSocket 服务共用同一 http.Server，
// 必须由这里按路径分发——否则 ws 库会对“非本服务路径”的请求直接 abortHandshake(400)，
// 导致 /signal 等其它路径永远连不上。
if (WS_AVAILABLE) {
  server.on('upgrade', (req, socket, head) => {
    const p = (req.url || '').split('?')[0];
    if (p === '/asr-realtime' && asrWss) {
      asrWss.handleUpgrade(req, socket, head, (ws) => asrWss.emit('connection', ws, req));
      return;
    }
    if (p === '/signal' && signalWss) {
      signalWss.handleUpgrade(req, socket, head, (ws) => signalWss.emit('connection', ws, req));
      return;
    }
    socket.destroy();
  });
}

if (require.main === module) {
  server.listen(PORT, () => {
    console.log('[加贝后端] 已启动 http://localhost:' + PORT + '  key=' + (API_KEY ? '已配置' : '未配置') + ' vision=' + VISION_PROVIDER + ' asr=' + ASR_PROVIDER + ' realtime-ws=/asr-realtime signal=/signal');
  });
}

module.exports = { extractWords, parseOcrText, app };
