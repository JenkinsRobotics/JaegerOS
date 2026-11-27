import { useEffect, useMemo, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import '../../jaeger_os/app/ui/theme.css';
import './style.css';
import { NodeMap } from './map';

type NodeRow = {
  id: string; slot: string; enabled: boolean; source: string; package: string;
  state: string; uptime_s: number | null; restarts: number;
  health_age_s: number | null; error: string;
  publishes: string[]; subscribes: string[];
};
type TopicRow = {
  topic: string; count: number; hz: number; age_s: number | null;
  binary: boolean; listeners: number; dropped: number;
  publishers: string[]; subscribers: string[];
};
type Param = {
  name: string; type: string; min: number | null; max: number | null;
  choices: (string | number)[]; default: unknown;
};
type Capability = { name: string; summary: string; available: boolean; params: Param[] };
type Operator = {
  error?: string; mode: string; modes: string[];
  estop: { engaged: boolean; reason: string };
  capabilities: Capability[]; log: string[];
};
type Message = { seq: number; t: number; topic: string; body: unknown };
type Snapshot = {
  app: { name: string; id: string; version: string; bus: string; mode: string };
  allow_publish: boolean; graph_known: boolean; operator: Operator | null;
  nodes: NodeRow[]; topics: TopicRow[];
  messages: Message[]; seq: number; now: number;
};

const TOKEN =
  document.querySelector<HTMLMetaElement>('meta[name=jaeger-dev-token]')?.content ?? '';
const KEEP = 500;   // messages held in the page
const SHOW = 200;   // of those, drawn at once

async function post(path: string, body: unknown): Promise<string> {
  const r = await fetch(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Jaeger-Dev': TOKEN },
    body: JSON.stringify(body),
  });
  const j = await r.json().catch(() => ({}));
  return r.ok ? '' : (j.error ?? `HTTP ${r.status}`);
}

/** Poll the app. Messages arrive as a delta (`after`), so a busy bus
 *  costs what is new, not everything again. */
function useSnapshot() {
  const [snap, setSnap] = useState<Snapshot | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  const [error, setError] = useState('');
  const [paused, setPaused] = useState(false);
  const pausedRef = useRef(false);
  pausedRef.current = paused;

  useEffect(() => {
    let after = 0, dead = false, timer = 0;
    const tick = async () => {
      // A hidden window costs nothing: no request, no render.
      if (document.hidden) { timer = window.setTimeout(tick, 1000); return; }
      try {
        const r = await fetch(`/api/snapshot?after=${after}`);
        const s: Snapshot = await r.json();
        if (dead) return;
        after = s.seq;
        setSnap(s);
        setError('');
        if (!pausedRef.current && s.messages.length)
          setMessages(m => [...m, ...s.messages].slice(-KEEP));
      } catch (e) {
        if (!dead) setError(String(e));
      }
      if (!dead) timer = window.setTimeout(tick, 500);
    };
    tick();
    return () => { dead = true; window.clearTimeout(timer); };
  }, []);

  return { snap, messages, error, paused, setPaused, clear: () => setMessages([]) };
}

function stateClass(state: string) {
  if (state === 'running') return 'ok';
  if (['disabled', 'not built', 'stopped'].includes(state)) return '';
  if (['starting', 'setup', 'restarting'].includes(state)) return 'warn';
  return 'bad';
}

function Nodes({ snap }: { snap: Snapshot }) {
  return (
    <>
      <h1>Nodes</h1>
      <p>What this app declared, what filled each slot, and whether it is running.</p>
      <div className="bar">
        <button onClick={() => post('/api/announce', {})}>Refresh topics</button>
        <span className="dim">Asks every node to report what it has published and
          subscribed to so far.</span>
      </div>
      <table>
        <thead><tr>
          <th>Node</th><th>Slot</th><th>Provided by</th><th>State</th>
          <th className="num">Uptime</th><th className="num">Restarts</th>
          <th>Talks to</th>
        </tr></thead>
        <tbody>{snap.nodes.map(n => (
          <tr key={n.id}>
            <td><b>{n.id}</b></td>
            <td>{n.slot || <span className="dim">—</span>}</td>
            <td className="mono">{n.source || n.package || '—'}</td>
            <td>
              <span className={`pill ${stateClass(n.state)}`}>{n.state}</span>
              {n.error && <div className="err">{n.error}</div>}
            </td>
            <td className="num">{n.uptime_s == null ? '—' : `${Math.round(n.uptime_s)}s`}</td>
            <td className="num">{n.restarts}</td>
            <td className="mono dim">
              {!snap.graph_known && 'unknown'}
              {n.subscribes.map(t => <div key={'s' + t}>← {t}</div>)}
              {n.publishes.map(t => <div key={'p' + t}>→ {t}</div>)}
            </td>
          </tr>
        ))}</tbody>
      </table>
    </>
  );
}

function Traffic({ snap, messages, paused, setPaused, clear }: {
  snap: Snapshot; messages: Message[]; paused: boolean;
  setPaused: (p: boolean) => void; clear: () => void;
}) {
  const [filter, setFilter] = useState('');
  const log = useRef<HTMLDivElement>(null);
  const shown = useMemo(
    () => messages.filter(m => m.topic.includes(filter)), [messages, filter]);
  const topics = snap.topics.filter(t => t.topic.includes(filter));

  // Follow the newest line unless the reader has scrolled up to look.
  useEffect(() => {
    const el = log.current;
    if (el && !paused && el.scrollHeight - el.scrollTop - el.clientHeight < 120)
      el.scrollTop = el.scrollHeight;
  }, [shown, paused]);

  return (
    <>
      <h1>Traffic</h1>
      <p>Every topic on the bus and the messages moving on it. Counts are exact;
        the log samples fast topics (5 a second each) and skips binary ones
        (audio, camera). Listeners and Dropped come from the bus itself: a topic
        with 0 listeners is output nobody reads, and drops mean a listener is
        too slow.</p>
      <div className="bar">
        <input placeholder="Filter by topic, e.g. /sense/" value={filter}
          onChange={e => setFilter(e.target.value)} aria-label="Filter by topic" />
        <button onClick={() => setPaused(!paused)}>{paused ? 'Resume' : 'Pause'}</button>
        <button onClick={clear}>Clear</button>
      </div>
      <div className="log mono" ref={log}>
        {shown.length === 0 && <div><span className="dim">No messages yet.</span></div>}
        {shown.slice(-SHOW).map(m => (
          <div key={m.seq}>
            <span className="t">{new Date(m.t * 1000).toLocaleTimeString()}</span>
            <span className="topic">{m.topic}</span>
            <span className="body">{JSON.stringify(m.body)}</span>
          </div>
        ))}
      </div>
      <table style={{ marginTop: 18 }}>
        <thead><tr>
          <th>Topic</th><th className="num">Rate</th><th className="num">Count</th>
          <th className="num">Listeners</th><th className="num">Dropped</th>
          <th>Announced by</th>
        </tr></thead>
        <tbody>{topics.map(t => (
          <tr key={t.topic} className="pick" onClick={() => setFilter(t.topic)}>
            <td className="mono">{t.topic}{t.binary && <span className="dim"> · binary</span>}</td>
            <td className="num">{t.hz ? `${t.hz}/s` : '—'}</td>
            <td className="num">{t.count}</td>
            <td className="num">{t.listeners || <span className="pill warn">0</span>}</td>
            <td className="num">{t.dropped ? <span className="pill bad">{t.dropped}</span> : 0}</td>
            <td className="dim">
              {t.publishers.length > 0 && <div>→ {t.publishers.join(', ')}</div>}
              {t.subscribers.length > 0 && <div>← {t.subscribers.join(', ')}</div>}
              {!t.publishers.length && !t.subscribers.length && '—'}
            </td>
          </tr>
        ))}</tbody>
      </table>
    </>
  );
}

// ── Voice ────────────────────────────────────────────────────────
// Built only from bus traffic, so it shows whatever pipeline the app
// runs — separate STT/agent/TTS modules today, an audio-native engine
// later — without knowing which one it is.
const VOICE: [string, RegExp][] = [
  ['heard', /transcript/], ['asked', /\/act\/chat$/], ['replied', /\/sense\/chat$/],
  ['speak', /\/act\/(speech|speak)$/], ['spoken', /spoken/],
  ['state', /agent_state|\/mode$/], ['gate', /gate|wake/],
];
const kindOf = (topic: string) => VOICE.find(([, re]) => re.test(topic))?.[0];
function textOf(body: unknown): string {
  const b = (body ?? {}) as Record<string, unknown>;
  for (const k of ['text', 'reply', 'content', 'state', 'phase', 'decision', 'reason'])
    if (typeof b[k] === 'string' && b[k]) return b[k] as string;
  return JSON.stringify(body);
}

function Voice({ snap, messages }: { snap: Snapshot; messages: Message[] }) {
  const events = messages.flatMap(m => {
    const kind = kindOf(m.topic);
    return kind ? [{ ...m, kind }] : [];
  });
  const mic = snap.topics.filter(t => /mic|audio\/in|\/pcm/.test(t.topic));
  const last = (kind: string) => [...events].reverse().find(e => e.kind === kind);
  const ago = (e?: { t: number }) => e ? `${Math.max(0, Math.round(snap.now - e.t))}s ago` : 'never';
  const tiles: [string, string, string][] = [
    ['Microphone', mic.some(t => t.hz > 0) ? `${Math.max(...mic.map(t => t.hz))}/s` : 'silent',
      mic.map(t => t.topic).join(', ') || 'no mic topic seen'],
    ['Last heard', ago(last('heard')), last('heard') ? textOf(last('heard')!.body) : '—'],
    ['Agent', last('state') ? textOf(last('state')!.body) : 'unknown', ago(last('state'))],
    ['Last spoken', ago(last('spoken') ?? last('speak')),
      last('speak') ? textOf(last('speak')!.body) : '—'],
  ];
  return (
    <>
      <h1>Voice</h1>
      <p>The conversation as the bus carries it: what was heard, what the agent
        answered, what was spoken, and the time between each step.</p>
      <div className="tiles">{tiles.map(([label, value, note]) => (
        <div className="tile" key={label}>
          <small>{label}</small><b>{value}</b><span className="dim">{note}</span>
        </div>
      ))}</div>
      <div className="log mono voice">
        {events.length === 0 && <div><span className="dim">
          No voice traffic yet. Speak, or send a chat message.</span></div>}
        {events.slice(-SHOW).map((e, i, all) => (
          <div key={e.seq}>
            <span className="t">{new Date(e.t * 1000).toLocaleTimeString()}</span>
            <span><span className={`pill ${e.kind === 'heard' || e.kind === 'asked' ? 'ok' : ''}`}>{e.kind}</span>
              {i > 0 && <span className="dim"> +{Math.round((e.t - all[i - 1].t) * 1000)} ms</span>}</span>
            <span className="body">{textOf(e.body)}</span>
          </div>
        ))}
      </div>
    </>
  );
}

// ── Operate ──────────────────────────────────────────────────────
// The app's own controls, drawn here. Every button sends what the app's
// native console sends, through the same gates; this page holds no
// limits and makes no decisions of its own.
function CapabilityRow({ cap, estop }: { cap: Capability; estop: boolean }) {
  const [args, setArgs] = useState<Record<string, unknown>>(
    () => Object.fromEntries(cap.params.map(p =>
      [p.name, p.default ?? (p.choices[0] ?? (p.type === 'bool' ? false : p.type === 'str' ? '' : 0))])));
  const [error, setError] = useState('');
  const set = (name: string, value: unknown) => setArgs(a => ({ ...a, [name]: value }));
  const invoke = async () =>
    setError(await post('/api/operator', { op: 'invoke', name: cap.name, args }));
  return (
    <div className="cap">
      <div>
        <b>{cap.name}</b> <span className="dim">{cap.summary}</span>
        {error && <div className="err">{error}</div>}
      </div>
      <div className="bar">
        {cap.params.map(p => (
          <label key={p.name}>
            <small>{p.name}{p.min != null && p.max != null && ` (${p.min}–${p.max})`}</small>
            {p.choices.length > 0 ? (
              <select value={String(args[p.name])} onChange={e => set(p.name, e.target.value)}>
                {p.choices.map(c => <option key={String(c)}>{String(c)}</option>)}
              </select>
            ) : p.type === 'bool' ? (
              <input type="checkbox" checked={!!args[p.name]}
                onChange={e => set(p.name, e.target.checked)} />
            ) : p.type === 'int' || p.type === 'float' ? (
              <input type="number" value={Number(args[p.name])}
                min={p.min ?? undefined} max={p.max ?? undefined}
                step={p.type === 'float' ? 0.1 : 1}
                onChange={e => set(p.name, p.type === 'int'
                  ? Math.round(Number(e.target.value)) : Number(e.target.value))} />
            ) : (
              <input value={String(args[p.name] ?? '')} onChange={e => set(p.name, e.target.value)} />
            )}
          </label>
        ))}
        <button onClick={invoke} disabled={!cap.available}
          title={cap.available ? '' : estop ? 'e-stop is latched' : 'not allowed in this mode'}>
          Invoke
        </button>
      </div>
    </div>
  );
}

function Operate({ op, app }: { op: Operator; app: string }) {
  const [error, setError] = useState('');
  const act = async (body: unknown) => setError(await post('/api/operator', body));
  if (op.error) return <><h1>Operate</h1><div className="note warn">{op.error}</div></>;
  return (
    <>
      <h1>Operate</h1>
      <p>{app}'s own controls. Each request goes through the same mode, safety and
        limit checks as the native console; refusals are shown in the log.</p>
      <div className={`estop ${op.estop.engaged ? 'on' : ''}`}>
        <button className="stop" onClick={() => act({ op: 'estop', engaged: true })}>E-STOP</button>
        <span>
          <b>{op.estop.engaged ? 'E-stop LATCHED' : 'E-stop clear'}</b>
          {op.estop.reason && <span className="dim"> — {op.estop.reason}</span>}
        </span>
        <button onClick={() => act({ op: 'estop', engaged: false })}
          disabled={!op.estop.engaged}>Release</button>
        <label>Mode{' '}
          <select value={op.mode} onChange={e => act({ op: 'mode', mode: e.target.value })}>
            {op.modes.map(m => <option key={m}>{m}</option>)}
          </select>
        </label>
      </div>
      {error && <p className="err">{error}</p>}
      <div className="split">
        <div>
          {op.capabilities.length === 0 &&
            <div className="note">This app declares no capabilities.</div>}
          {op.capabilities.map(c =>
            <CapabilityRow key={c.name} cap={c} estop={op.estop.engaged} />)}
        </div>
        <div className="log mono oplog">
          {op.log.length === 0 && <div><span className="dim">Nothing sent yet.</span></div>}
          {op.log.map((line, i) => <div key={i}><span className="body">{line}</span></div>)}
        </div>
      </div>
    </>
  );
}

function Send({ snap, messages }: { snap: Snapshot; messages: Message[] }) {
  const [topic, setTopic] = useState('');
  const [body, setBody] = useState('{\n}');
  const [result, setResult] = useState('');
  const choices = snap.topics.filter(t => !t.binary).map(t => t.topic);

  if (!snap.allow_publish)
    return (
      <>
        <h1>Send</h1>
        <div className="note warn">
          Sending is off for {snap.app.name}. A message on this bus can act on
          real hardware, so the app has to opt in: set <code>allow_publish = true</code>{' '}
          under <code>[config.devui]</code> in its manifest.
        </div>
      </>
    );

  const send = async () => {
    let parsed: unknown;
    try { parsed = JSON.parse(body); } catch (e) { setResult(`Not valid JSON: ${e}`); return; }
    const err = await post('/api/publish', { topic, body: parsed });
    setResult(err || `Sent to ${topic}`);
  };
  // Start from the last real message on the topic: its fields are the schema.
  const useLast = () => {
    const last = [...messages].reverse().find(m => m.topic === topic);
    if (last) setBody(JSON.stringify(last.body, null, 2));
    else setResult('No message seen on that topic yet.');
  };

  return (
    <>
      <h1>Send</h1>
      <p>Put one message on the bus. It is checked against the topic's schema first.</p>
      <div className="bar">
        <input list="topics" placeholder="Topic" value={topic}
          onChange={e => setTopic(e.target.value)} aria-label="Topic" />
        <datalist id="topics">{choices.map(t => <option key={t} value={t} />)}</datalist>
        <button onClick={useLast} disabled={!topic}>Copy last message</button>
        <button onClick={send} disabled={!topic}>Send</button>
      </div>
      <textarea className="mono" value={body} onChange={e => setBody(e.target.value)}
        aria-label="Message body (JSON)" spellCheck={false} />
      {result && <p className={result.startsWith('Sent') ? 'dim' : 'err'}>{result}</p>}
    </>
  );
}

type Panel = 'Operate' | 'Map' | 'Nodes' | 'Traffic' | 'Voice' | 'Send';

function App() {
  const { snap, messages, error, paused, setPaused, clear } = useSnapshot();
  const [picked, setPanel] = useState<Panel | null>((location.hash.slice(1) as Panel) || null);   // #Map opens on the map

  useEffect(() => { if (snap) document.title = `${snap.app.name} — Dev`; }, [snap?.app.name]);

  if (!snap)
    return <main><p>{error ? `Cannot reach the app: ${error}` : 'Connecting…'}</p></main>;

  const down = snap.nodes.filter(n => n.enabled && n.state !== 'running').length;
  const PANELS: Panel[] = [...(snap.operator ? ['Operate' as Panel] : []),
    'Map', 'Nodes', 'Traffic', 'Voice', 'Send'];
  const panel = picked && PANELS.includes(picked) ? picked : PANELS[0];
  return (
    <div className="app">
      <nav>
        <div className="identity">
          <span className="logo">J</span>
          <span><b>{snap.app.name}</b><small>dev interface</small></span>
        </div>
        {PANELS.map(p => (
          <button key={p} aria-current={p === panel ? 'page' : undefined}
            onClick={() => setPanel(p)}>
            {p}{p === 'Nodes' && down > 0 && <> <span className="pill bad">{down}</span></>}
            {p === 'Operate' && snap.operator?.estop?.engaged && <> <span className="pill bad">stop</span></>}
          </button>
        ))}
        <div className="foot">
          {snap.app.id && <div>{snap.app.id}</div>}
          <div>v{snap.app.version} · {snap.app.bus} bus · {snap.app.mode}</div>
          {error && <div className="err">connection lost</div>}
        </div>
      </nav>
      <main>
        {panel === 'Operate' && snap.operator &&
          <Operate op={snap.operator} app={snap.app.name} />}
        {panel === 'Map' && <NodeMap app={snap.app.name} nodes={snap.nodes} topics={snap.topics} />}
        {panel === 'Nodes' && <Nodes snap={snap} />}
        {panel === 'Voice' && <Voice snap={snap} messages={messages} />}
        {panel === 'Traffic' && <Traffic snap={snap} messages={messages}
          paused={paused} setPaused={setPaused} clear={clear} />}
        {panel === 'Send' && <Send snap={snap} messages={messages} />}
      </main>
    </div>
  );
}

createRoot(document.getElementById('root')!).render(<App />);
