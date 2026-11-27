// The node map: every node of the running app as a card, every topic as a wire. Same look as Jaeger Avatar's
// Data flow view (app/web/flow.html there), but nothing here is written by hand: cards come from the app's manifest,
// ports and wires from who the bus saw publish and subscribe. So it is right for any Jaeger app, and a wire that
// should exist and does not is a finding, not a drawing mistake.
import { useLayoutEffect, useMemo, useRef, useState } from 'react';

type NodeRow = { id: string; slot: string; enabled: boolean; source: string; state: string; restarts: number; error: string; inside?: Record<string, string> };
type TopicRow = { topic: string; count: number; hz: number; age_s: number | null; dropped: number; publishers: string[]; subscribers: string[] };
type Card = { id: string; node?: NodeRow; in: string[]; out: string[]; inside: [string, string, boolean][]; col: number; row: number };
type Wire = { from: string; to: string; topic: string };

const TYPES: [string, RegExp][] = [   // first match wins; the type colours the wire
  ['audio', /audio|mic|pcm|speaker/], ['video', /video|camera|display|vision|frame/],
  ['text', /transcript|reply|speech|speak|stt|log/], ['motion', /motion|motor|proprio|light|touch|telemetry/],
];
const typeOf = (t: string) => TYPES.find(([, re]) => re.test(t))?.[0] ?? 'commands';
const LIVE_S = 1.2;

// Layout, after Jaeger Avatar's flow-graph.js: two rows of cards, wires only in the gutters between columns and in
// the band between the rows. A wire to the next column at the same height runs straight; any other leaves through
// its port's own slot in the gutter, runs along a lane in the band, and enters through the target port's slot.
// ponytail: two rows, so a big app scrolls sideways. More rows need a band per row pair; add when an app needs it.
const NW = 250, HEAD = 44, PAD = 10, ROW = 20, INS = 18, GUT = 60, STEP = 7, LANE = 9;
const X = (c: number) => 28 + c * (NW + GUT);
const cardH = (c: Card) => HEAD + 2 * PAD + ROW * (c.in.length + c.out.length) + 13 + INS * c.inside.length + 26;

function build(nodes: NodeRow[], topics: TopicRow[]) {
  const shown = topics.filter(t => !t.topic.startsWith('/sys/'));   // heartbeats: every node to one reader, all noise
  const cards = new Map<string, Card>();
  const card = (id: string) => cards.get(id) ?? cards.set(id, { id, in: [], out: [], inside: [], col: 0, row: 0 }).get(id)!;
  for (const n of nodes) card(n.id).node = n;
  const wires: Wire[] = [];
  for (const t of shown) {
    for (const p of t.publishers) card(p).out.push(t.topic);
    for (const s of t.subscribers) card(s).in.push(t.topic);
    for (const p of t.publishers) for (const s of t.subscribers) if (p !== s) wires.push({ from: p, to: s, topic: t.topic });
  }
  // Order: sources first, then by distance from a source (breadth-first, so a loop cannot run away).
  const depth = new Map<string, number>(), fed = new Set(wires.map(w => w.to));
  let queue = [...cards.keys()].filter(k => !fed.has(k));
  if (!queue.length) queue = [...cards.keys()].slice(0, 1);
  queue.forEach(k => depth.set(k, 0));
  for (let k; (k = queue.shift()) !== undefined;)
    for (const w of wires) if (w.from === k && !depth.has(w.to)) { depth.set(w.to, depth.get(k)! + 1); queue.push(w.to); }
  const wired = (c: Card) => (c.in.length + c.out.length ? 0 : 1);   // cards with no traffic go last
  const order = [...cards.values()].sort((a, b) => wired(a) - wired(b) || (depth.get(a.id) ?? 99) - (depth.get(b.id) ?? 99) || a.id.localeCompare(b.id));
  const cols = Math.max(1, Math.ceil(order.length / 2));
  order.forEach((c, i) => {
    c.col = i % cols; c.row = i < cols ? 0 : 1;
    const n = c.node;
    c.inside = n
      ? [[n.state, n.enabled ? '' : 'disabled in the manifest', n.state === 'running'], [n.slot ? `slot ${n.slot}` : 'factory', n.source, true],
        ...Object.entries(n.inside ?? {}).map(([part, what]) => [part, what, true] as [string, string, boolean]),
        ...(n.restarts ? [['restarts', String(n.restarts), false] as [string, string, boolean]] : [])]
      : [['app code', 'not a node in the manifest', true]];
  });
  return { order, wires, cols };
}

function layout(order: Card[], wires: Wire[], cols: number) {
  const by = new Map(order.map(c => [c.id, c]));
  const rowH = (r: number) => Math.max(0, ...order.filter(c => c.row === r).map(cardH)), band = 48 + rowH(0);
  type End = { r: string; col: number; row: number; i: number };
  const end = (id: string, topic: string, out: boolean): End => {
    const c = by.get(id)!;   // outputs are listed under the inputs, so they never share a line
    return { r: `${id}>${out ? 'o' : 'i'}>${topic}`, col: c.col, row: c.row, i: out ? c.in.length + c.out.indexOf(topic) : c.in.indexOf(topic) };
  };
  const ws = wires.map(w => {
    const a = end(w.from, w.topic, true), b = end(w.to, w.topic, false), next = a.col + 1 === b.col;
    return { a, b, next, straight: next && a.row === b.row && a.i === b.i };
  });
  const near = (e: End) => (e.row ? e.i : -1 - e.i);
  const slots = (list: [number, End][], x: (g: number, s: number) => number) => {
    const at: Record<string, number> = {}, n: Record<number, number> = {};
    for (const [g, e] of list.sort((p, q) => near(p[1]) - near(q[1]))) at[e.r] ??= x(g, (n[g] = (n[g] ?? -1) + 1));
    return at;
  };
  const outX = slots(ws.filter(w => !w.straight).map(w => [w.a.col, w.a]), (g, s) => X(g) + NW + 10 + STEP * s);
  const inX = slots(ws.filter(w => !w.next).map(w => [w.b.col - 1, w.b]), (g, s) => X(g + 1) - 10 - STEP * s);
  type Run = { lo: number; hi: number; y: number };
  const lanes: Run[][] = [], laneOf: Record<string, Run> = {};
  for (const w of ws.filter(w => !w.next)) {
    const run = (laneOf[w.a.r] ??= { lo: outX[w.a.r], hi: outX[w.a.r], y: 0 });
    run.lo = Math.min(run.lo, inX[w.b.r]); run.hi = Math.max(run.hi, inX[w.b.r]);
  }
  for (const run of Object.values(laneOf).sort((p, q) => (q.hi - q.lo) - (p.hi - p.lo))) {   // longest first
    let i = lanes.findIndex(l => l.every(o => run.hi < o.lo - 12 || run.lo > o.hi + 12));
    if (i < 0) i = lanes.push([]) - 1;
    lanes[i].push(run); run.y = band + 16 + LANE * i;
  }
  const Y = [48, band + 32 + LANE * Math.max(0, lanes.length - 1)];
  const GW = X(cols - 1) + NW + 36, GH = Y[1] + rowH(1) + 30;
  const py = (e: End) => Y[e.row] + HEAD + PAD + ROW / 2 + ROW * e.i;
  const routes = ws.map(({ a, b, next, straight }) => {
    const p = { x: X(a.col) + NW, y: py(a) }, q = { x: X(b.col), y: py(b) }, xo = outX[a.r], xi = inX[b.r], y = laneOf[a.r]?.y;
    return straight ? [p, q] : next ? [p, { x: xo, y: p.y }, { x: xo, y: q.y }, q]
      : [p, { x: xo, y: p.y }, { x: xo, y }, { x: xi, y }, { x: xi, y: q.y }, q];
  });
  return { GW, GH, Y, routes };
}

function rounded(points: { x: number; y: number }[], radius = 10) {   // straight runs with rounded corners
  const pts = points.filter((q, i) => !i || q.x !== points[i - 1].x || q.y !== points[i - 1].y);
  let d = `M${pts[0].x} ${pts[0].y}`;
  for (let i = 1; i < pts.length - 1; i++) {
    const a = pts[i - 1], b = pts[i], c = pts[i + 1], inn = Math.hypot(b.x - a.x, b.y - a.y), out = Math.hypot(c.x - b.x, c.y - b.y), r = Math.min(radius, inn / 2, out / 2);
    d += `L${b.x + (a.x - b.x) * r / inn} ${b.y + (a.y - b.y) * r / inn}Q${b.x} ${b.y} ${b.x + (c.x - b.x) * r / out} ${b.y + (c.y - b.y) * r / out}`;
  }
  return `${d}L${pts[pts.length - 1].x} ${pts[pts.length - 1].y}`;
}

export function NodeMap({ app, nodes, topics }: { app: string; nodes: NodeRow[]; topics: TopicRow[] }) {
  // The drawing changes only when the wiring does, not on every poll.
  const shape = nodes.map(n => n.id).join() + '|' + topics.map(t => `${t.topic}<${t.publishers}>${t.subscribers}`).join();
  const g = useMemo(() => { const b = build(nodes, topics); return { ...b, ...layout(b.order, b.wires, b.cols) }; }, [shape]);
  const [hover, setHover] = useState(''), [picked, setPicked] = useState('');
  const wrap = useRef<HTMLDivElement>(null), [zoom, setZoom] = useState(1);
  useLayoutEffect(() => {
    const fit = () => setZoom(Math.max(.6, Math.min(1, (wrap.current?.clientWidth ?? g.GW) / g.GW)));   // below 60% it scrolls
    fit(); addEventListener('resize', fit); return () => removeEventListener('resize', fit);
  }, [g.GW]);

  const row = new Map(topics.map(t => [t.topic, t]));
  const live = (t: string) => { const a = row.get(t)?.age_s; return a != null && a < LIVE_S; };
  const sel = g.order.find(c => c.id === picked);
  const line = (t: string) => { const r = row.get(t)!; return `${t} · ${r.count} msgs${live(t) ? ` · ${r.hz}/s` : ''}${r.dropped ? ` · ${r.dropped} dropped` : ''}`; };

  return (<>
    <h1>Node map</h1>
    <p>Every node of {app} and what it sends to whom, as the bus sees it right now.</p>
    <div className="map" ref={wrap} style={{ height: g.GH * zoom }}>
      <div className="graph" style={{ width: g.GW, height: g.GH, transform: `scale(${zoom})` }} onMouseLeave={() => setHover('')}>
        <svg width={g.GW} height={g.GH}>
          {g.wires.map((w, i) => {
            const d = rounded(g.routes[i]), a = g.routes[i][0], b = g.routes[i][g.routes[i].length - 1];
            const cls = `route${live(w.topic) ? ' live' : ''}${hover && hover !== w.from && hover !== w.to ? ' muted' : ''}`;
            return (<g key={i} className={cls} style={{ color: `var(--${typeOf(w.topic)})` }}>
              <path className="clear" d={d} /><path className="line" d={d} /><path className="signal" d={d} />
              <circle cx={a.x} cy={a.y} r="4.5" /><circle cx={b.x} cy={b.y} r="4.5" /></g>);
          })}
        </svg>
        <div className="gtop"><span className="badge">{app}</span>
          <span className="badge">{g.order.length} nodes · {g.wires.length} connections</span></div>
        {g.order.map(c => {
          const n = c.node, busy = [...c.in, ...c.out].some(live);
          const sent = c.out.reduce((s, t) => s + (row.get(t)?.count ?? 0), 0);
          const bad = n && n.enabled && n.state !== 'running';
          return (
            <div key={c.id} className={`node${busy ? ' live' : ''}${bad ? ' bad' : ''}`} data-owner={n ? 'node' : 'part'}
              data-selected={c.id === picked || undefined} style={{ left: X(c.col), top: g.Y[c.row], width: NW }}
              onMouseEnter={() => setHover(c.id)} onClick={() => setPicked(c.id === picked ? '' : c.id)}>
              <div className="nhead"><i /><div><strong>{c.id}</strong><span>{n ? 'Node' : 'App part'}</span></div><b>{sent}</b></div>
              <div className="nports">
                {c.in.map(t => <span key={'i' + t}><i />{t}</span>)}
                {c.out.map(t => <span key={'o' + t} className="out">{t}<i style={{ background: `var(--${typeOf(t)})` }} /></span>)}
              </div>
              <div className="ninside">{c.inside.map(([name, note, on]) =>
                <span key={name} className={on ? 'on' : ''}><i /><b>{name}</b><em>{note}</em></span>)}</div>
              <div className="nlast">{n?.error || (busy ? 'active' : '—')}</div>
            </div>);
        })}
      </div>
    </div>
    <div className="legend">
      <span><i style={{ background: '#36d6c3' }} />Node</span><span><i style={{ background: '#a0b1c2' }} />App part (not a node)</span>
      {['audio', 'text', 'commands', 'motion', 'video'].map(t => <span key={t}><i className="w" style={{ background: `var(--${t})` }} />{t}</span>)}
    </div>
    <p className="note">
      {sel ? (<>
        <b>{sel.id}</b> · {sel.node ? `${sel.node.state} · ${sel.node.source}` : 'app code that uses the bus directly'}
        {sel.in.length > 0 && <><br /><b>Takes</b> {sel.in.map(line).join('  ·  ')}</>}
        {sel.out.length > 0 && <><br /><b>Sends</b> {sel.out.map(line).join('  ·  ')}</>}
        {sel.node?.error && <><br /><span className="err">{sel.node.error}</span></>}
      </>) : (<>Click a card for its topics and counts; point at one to see only its wires. Inputs are listed first, outputs
        under them. A wire lights while its topic carried a message in the last second. A sender appears once it has
        sent something; a port with no wire has nobody on the other end. System topics (/sys/…) are left out.</>)}
    </p>
  </>);
}
