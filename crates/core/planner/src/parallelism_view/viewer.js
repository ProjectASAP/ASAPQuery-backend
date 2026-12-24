// The parallelism viewer's page: draws a `asapdb-parallelism/v1` view
// (planner::parallelism_view) with the legend table (legend.json), both
// inlined into the page. No library, no network: one file that opens
// offline. Under Node it only exports the color mapping, for
// viewer.test.js.
'use strict';

// Each view value the page colors, mapped to its legend.json key. An
// unknown value throws: the page never colors a variant it does not know.
const DATA_KEY = Object.freeze({
  none: 'data_none',
  by_series: 'data_by_series',
  by_time: 'data_by_time',
});
const BUILT_KEY = Object.freeze({
  as_samples_arrive: 'built_as_samples_arrive',
  when_window_closes: 'built_when_window_closes',
  by_collector: 'built_by_collector',
});
const EDGE_KEY = Object.freeze({
  within: 'edge_within',
  waits: 'edge_waits',
  via_store: 'edge_via_store',
  duplicates: 'edge_duplicates',
});

function lookup(table, value, what) {
  const key = table[value];
  if (key === undefined) throw new Error(`no legend key for ${what} ${JSON.stringify(value)}`);
  return key;
}

/** The legend key of a node placement's fill (its data parallelism). */
function placementKey(placement) {
  return lookup(DATA_KEY, placement.data.kind, 'data parallelism');
}

/** The legend keys of every mark a placement shows: fill, duplicated, merge point. */
function placementKeys(placement) {
  const keys = [placementKey(placement)];
  if (placement.duplicated) keys.push('duplicated');
  if (placement.merge_point) keys.push('merge_point');
  return keys;
}

/** The legend key of a task's build timing (its box border); null for a query task. */
function builtKey(task) {
  return task.built == null ? null : lookup(BUILT_KEY, task.built, 'build timing');
}

/** The legend key of an edge. */
function edgeKey(edge) {
  return lookup(EDGE_KEY, edge.kind, 'edge kind');
}

/** The color of legend entry `key`, light or dark. */
function legendColor(legend, key, dark) {
  const entry = legend[key];
  if (!entry) throw new Error(`no legend entry ${JSON.stringify(key)}`);
  return dark ? entry.dark : entry.light;
}

function dataText(data) {
  switch (data.kind) {
    case 'by_series': return `×${data.copies} by series_id % ${data.copies}`;
    case 'by_time': return `by time: ${data.steps_in_flight} steps in flight`;
    default: return 'serial (one copy)';
  }
}

const BUILT_TEXT = {
  as_samples_arrive: 'as samples arrive',
  when_window_closes: 'when the window closes',
  by_collector: 'by the collector',
};

const LANE_TEXT = {
  none: 'no parallelism: one task, one copy',
  data: 'data parallelism inside its one task',
  node: 'node parallelism between tasks',
  mix: 'mix: node parallelism between tasks, data parallelism inside',
};

// ── The page ────────────────────────────────────────────────────────────

function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs || {})) {
    if (name === 'class') node.className = value;
    else if (name === 'style') node.style.cssText = value;
    else if (name.startsWith('on')) node.addEventListener(name.slice(2), value);
    else node.setAttribute(name, value);
  }
  for (const child of children) {
    if (child == null) continue;
    node.append(child instanceof Node ? child : String(child));
  }
  return node;
}

/** CSS variables `--c-<key>` for every legend entry, light and dark. */
function legendStyle(legend) {
  const vars = dark => Object.keys(legend).map(key => `--c-${key}: ${legendColor(legend, key, dark)};`).join(' ');
  return `:root { ${vars(false)} }\n`
    + `@media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) { ${vars(true)} } }\n`
    + `:root[data-theme="dark"] { ${vars(true)} }\n`;
}

function swatch(key) {
  if (key.startsWith('edge_')) {
    const style = key === 'edge_via_store' ? 'dashed' : key === 'edge_duplicates' ? 'dotted' : 'solid';
    return el('i', {class: 'swatch line', style: `border-top-color: var(--c-${key}); border-top-style: ${style}`});
  }
  if (key.startsWith('built_')) {
    return el('i', {class: 'swatch', style: `border-left: 5px solid var(--c-${key})`});
  }
  if (key === 'merge_point') return el('i', {class: 'swatch', style: `border: 3px double var(--c-${key})`});
  if (key === 'duplicated') return el('i', {class: 'swatch', style: hatch(key)});
  return el('i', {class: 'swatch', style: `background: var(--c-${key})`});
}

function hatch(key) {
  return `background-image: repeating-linear-gradient(135deg, transparent 0 5px, var(--c-${key}) 5px 7px)`;
}

function nodeStyle(placement) {
  const parts = [`background-color: var(--c-${placementKey(placement)})`];
  if (placement.duplicated) parts.push(hatch('duplicated'));
  if (placement.merge_point) parts.push('border: 3px double var(--c-merge_point)');
  return parts.join('; ');
}

function render(view, legend) {
  document.head.append(el('style', {}, legendStyle(legend)));
  const nodes = new Map(view.nodes.map(node => [node.id, node]));
  const tasks = new Map([...view.ingest.tasks, ...view.query.tasks].map(task => [task.id, task]));

  const queries = document.getElementById('queries');
  for (const query of view.queries) {
    queries.append(el('li', {}, el('span', {class: 'qname'}, query.name), el('code', {}, query.text)));
  }
  const legendBox = document.getElementById('legend');
  for (const key of Object.keys(legend)) {
    legendBox.append(el('span', {}, swatch(key), legend[key].label));
  }

  const details = document.getElementById('details');
  const show = (title, rows) => {
    details.replaceChildren(el('h2', {}, title),
      el('dl', {}, ...rows.filter(([, value]) => value !== '' && value != null)
        .flatMap(([name, value]) => [el('dt', {}, name), el('dd', {}, value)])));
  };
  const taskRows = task => [
    ['task', task.label],
    ['data parallelism', dataText(task.data_parallelism)],
    ['built', task.built ? BUILT_TEXT[task.built] : ''],
    ['refresh', task.refresh || ''],
    ['outputs', task.outputs.join(', ')],
    ['waits for', task.waits_for.join(', ') || '-'],
    ['one window at a time', task.built ? (task.one_window_at_a_time ? 'yes' : 'no') : ''],
    ['shared', task.built ? '' : (task.shared ? 'yes: single flight' : 'no')],
    ['why', task.why],
  ];
  let selected = null;
  const select = (button, task, placement) => {
    if (selected) selected.classList.remove('selected');
    selected = button;
    button.classList.add('selected');
    const node = nodes.get(placement.node) || {};
    show(`node ${placement.node}`, [
      ['operator', `${node.operator || '?'}${node.metric ? ' ' + node.metric : ''}`],
      ['root of', (node.root_of || []).join(', ')],
      ['data parallelism', dataText(placement.data)],
      ['merge point', placement.merge_point || ''],
      ['duplicated', placement.duplicated ? `×${placement.duplicated.times}: ${placement.duplicated.why}` : ''],
      ['mergeability by series', node.mergeability_by_series],
      ['mergeability by time', node.mergeability_by_time],
      ...taskRows(task),
    ]);
  };

  const lanes = document.getElementById('lanes');
  // Parsed as HTML, an <svg> element gets the SVG namespace.
  lanes.insertAdjacentHTML('beforeend', '<svg class="edges"></svg>');
  const svg = lanes.lastElementChild;
  const buttons = new Map();
  const laneMeta = {
    ingest: lane => [el('b', {}, 'ingest'), el('code', {}, `shards ${lane.shards}, close-time workers ${lane.close_time_workers}`), ` · ${lane.tasks.length ? LANE_TEXT[lane.kind] : 'no task'}`],
    query: lane => [el('b', {}, 'query'), el('code', {}, `workers ${lane.workers}, data parallelism by time: ${lane.range_steps_in_flight} range steps in flight`), ` · ${lane.tasks.length ? LANE_TEXT[lane.kind] : 'no task'}`],
  };
  for (const name of ['ingest', 'query']) {
    const lane = view[name];
    const box = el('div', {class: 'tasks'});
    for (const task of lane.tasks) {
      const key = builtKey(task);
      const border = key ? `border-left-color: var(--c-${key})` : 'border-left-color: var(--accent)';
      const badges = [task.refresh ? `refresh ${task.refresh}` : null,
        task.one_window_at_a_time ? '1 window at a time' : null,
        task.waits_for.length ? `waits for ${task.waits_for.join(', ')}` : null].filter(Boolean).join(' · ');
      const body = el('div', {class: 'task-body'});
      const layers = [...new Set(task.nodes.map(p => p.layer))].sort((a, b) => b - a);
      for (const layer of layers) {
        const row = el('div', {class: 'row'});
        for (const placement of task.nodes.filter(p => p.layer === layer)) {
          const node = nodes.get(placement.node) || {};
          const marks = [placement.data.kind === 'by_series' ? `×${placement.data.copies}` : null,
            placement.duplicated ? `dup ×${placement.duplicated.times}` : null,
            placement.merge_point ? `merge: ${placement.merge_point}` : null,
            node.root_of && node.root_of.length ? `${node.root_of.join(', ')} root` : null,
            node.root_of && node.root_of.length && placement.data.kind === 'by_time' ? `by time: ${placement.data.steps_in_flight} steps in flight` : null,
          ].filter(Boolean).join(' · ');
          const button = el('button', {class: 'node', style: nodeStyle(placement), title: dataText(placement.data)},
            `${placement.node} ${node.operator || '?'}${node.metric ? ' ' + node.metric : ''}`,
            marks ? el('span', {class: 'marks'}, marks) : null);
          button.addEventListener('click', () => select(button, task, placement));
          buttons.set(`${task.id}/${placement.node}`, button);
          row.append(button);
        }
        body.append(row);
      }
      const head = el('button', {class: 'task-head'}, task.label, badges ? el('small', {}, badges) : null);
      head.addEventListener('click', () => show(`task ${task.id}`, taskRows(task)));
      box.append(el('div', {class: 'task', style: border}, head, body));
    }
    if (!lane.tasks.length) box.append(el('p', {class: 'lede'}, 'no task'));
    lanes.append(el('section', {class: 'lane'}, el('div', {class: 'lane-meta'}, ...laneMeta[name](lane)), box));
  }
  document.getElementById('footer').textContent = `${view.schema} · ${tasks.size} tasks · ${view.edges.length} edges`;

  const showWithin = document.getElementById('showWithin');
  const draw = () => drawEdges(svg, lanes, view.edges, buttons, showWithin.checked);
  showWithin.addEventListener('change', draw);
  window.addEventListener('resize', draw);
  draw();
}

/** Draws every edge as a curve between its two node buttons. */
function drawEdges(svg, container, edges, buttons, showWithin) {
  const ns = svg.namespaceURI;
  const origin = container.getBoundingClientRect();
  svg.replaceChildren();
  const defs = document.createElementNS(ns, 'defs');
  for (const key of Object.values(EDGE_KEY)) {
    const marker = document.createElementNS(ns, 'marker');
    for (const [name, value] of Object.entries({id: `arrow-${key}`, viewBox: '0 0 10 10', refX: '9', refY: '5', markerWidth: '7', markerHeight: '7', orient: 'auto-start-reverse'})) {
      marker.setAttribute(name, value);
    }
    const tip = document.createElementNS(ns, 'path');
    tip.setAttribute('d', 'M0,0 L10,5 L0,10 z');
    tip.style.fill = `var(--c-${key})`;
    marker.append(tip);
    defs.append(marker);
  }
  svg.append(defs);
  for (const edge of edges) {
    if (edge.kind === 'within' && !showWithin) continue;
    const from = buttons.get(`${edge.from.task}/${edge.from.node}`);
    const to = buttons.get(`${edge.to.task}/${edge.to.node}`);
    if (!from || !to) continue;
    const a = from.getBoundingClientRect();
    const b = to.getBoundingClientRect();
    const ax = a.left + a.width / 2 - origin.left;
    const bx = b.left + b.width / 2 - origin.left;
    let ay; let by;
    if (b.bottom <= a.top) { ay = a.top - origin.top; by = b.bottom - origin.top; }
    else if (b.top >= a.bottom) { ay = a.bottom - origin.top; by = b.top - origin.top; }
    else { ay = a.top + a.height / 2 - origin.top; by = b.top + b.height / 2 - origin.top; }
    const bend = Math.max(20, Math.abs(by - ay) / 2);
    const dir = by < ay ? -1 : 1;
    const path = document.createElementNS(ns, 'path');
    path.setAttribute('d', `M${ax},${ay} C${ax},${ay + dir * bend} ${bx},${by - dir * bend} ${bx},${by}`);
    const key = edgeKey(edge);
    path.style.fill = 'none';
    path.style.stroke = `var(--c-${key})`;
    path.style.strokeWidth = edge.kind === 'waits' ? '2.5' : '1.5';
    if (edge.kind === 'via_store') path.style.strokeDasharray = '6 4';
    if (edge.kind === 'duplicates') path.style.strokeDasharray = '2 3';
    path.setAttribute('marker-end', `url(#arrow-${key})`);
    svg.append(path);
  }
}

if (typeof module === 'object' && module.exports) {
  module.exports = {DATA_KEY, BUILT_KEY, EDGE_KEY, placementKey, placementKeys, builtKey, edgeKey, legendColor};
} else {
  render(JSON.parse(document.getElementById('view-data').textContent),
    JSON.parse(document.getElementById('legend-data').textContent));
}
