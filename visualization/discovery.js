// Keep the same catalog and filter state across hash navigation and browser history.
const el = id => document.getElementById(id);
const index = new Map(markets.map(m => [m.id, m]));
const storageKey = "realestate-intel.watch.v1";
const watched = new Set();
const unavailable = () => el("storage").textContent = "Browser storage unavailable. Watchlist applies to this session only.";
try {
  const ids = JSON.parse(localStorage.getItem(storageKey) || "[]");
  if (Array.isArray(ids)) ids.filter(id => index.has(id)).forEach(id => watched.add(id));
} catch { unavailable(); }

function node(tag, text, href) {
  const item = document.createElement(tag);
  item.textContent = text;
  if (href) item.href = "#" + href;
  return item;
}

function link(m) {
  return node("a", m.name, m.id);
}

function row(m, comparison = false) {
  const box = node("div", "");
  box.className = "market";
  const title = node("div", "");
  title.append(link(m), node("small", m.model + " · " + m.level + " · " +
    (m.evidence ? "Evidence available" : "No market evidence")));
  const badge = node("span", evidenceLabels[m.completeness]);
  badge.className = "completeness " + m.completeness;
  const toggle = node("button", watched.has(m.id) ? "✓ Watching" : "+ Watch");
  toggle.setAttribute("aria-pressed", watched.has(m.id));
  toggle.setAttribute("aria-label", "Watch " + m.name);
  toggle.onclick = () => {
    if (!watched.delete(m.id)) watched.add(m.id);
    try { localStorage.setItem(storageKey, JSON.stringify([...watched].sort())); }
    catch { unavailable(); }
    toggle.textContent = watched.has(m.id) ? "✓ Watching" : "+ Watch";
    toggle.setAttribute("aria-pressed", watched.has(m.id));
    if (!el("compare").hidden) showComparison();
    if (!el("home").hidden) showSaved();
    if (!el("explore").hidden && el("only").checked) filter();
  };
  if (comparison) {
    const fields = node("dl", "");
    const values = {
      Model: m.model,
      Geography: m.level,
      Evidence: m.evidence ? "Available through cutoff" : "No evidence through cutoff",
      Classification: m.status,
      "Reporting cutoff": m.cutoff
    };
    for (const [label, value] of Object.entries(values)) {
      fields.append(node("dt", label), node("dd", value));
    }
    box.append(link(m), badge, fields, toggle);
  } else box.append(title, badge, node("span", m.status), toggle);
  return box;
}

for (const [key, label] of Object.entries(evidenceLabels)) {
  el("completeness").add(new Option(label, key));
}
for (const status of new Set(markets.map(m => m.status))) el("status").add(new Option(status));
for (const level of new Set(markets.map(m => m.level))) {
  el("level").add(new Option(level));
  const group = markets.filter(m => m.level === level);
  const card = node("section", "");
  const total = group.length;
  const current = group.filter(m => m.current).length;
  const evidence = group.filter(m => m.evidence).length;
  const breakdown = node("div", "");
  breakdown.className = "breakdown";
  for (const [key, label] of Object.entries(evidenceLabels)) {
    const line = node("div", label);
    line.append(node("b", group.filter(m => m.completeness === key).length));
    breakdown.append(line);
  }
  const browse = node("button", "Browse all " + total + " →");
  browse.onclick = () => { reset(); el("level").value = level; location.hash = "explore"; };
  card.append(node("h2", group[0].model + " · " + level),
    node("p", total + (group[0].model === "Macro" ? " represented markets" : " eligible markets")),
    node("strong", current + " / " + total), node("p", "Currently classified"),
    node("p", evidence + " / " + total + " with evidence through cutoff"), breakdown, browse);
  el("coverage").append(card);
  const roots = group.filter(m => !m.parent);
  if (!roots.length) continue;
  const branch = node("details", "");
  branch.append(node("summary", (level === "ZIP" ? "ZIPs without a linked county" : level) + " · " + roots.length));
  for (const m of roots) {
    const children = markets.filter(other => other.parent === m.id);
    if (!children.length) branch.append(link(m));
    else {
      const family = node("details", "");
      family.append(node("summary", m.name + " · " + children.length + " ZIPs"), link(m), ...children.map(link));
      branch.append(family);
    }
  }
  el("tree").append(branch);
}

function showSaved() {
  const saved = markets.filter(m => watched.has(m.id));
  el("saved").replaceChildren(...saved.map(m => row(m)));
  if (!saved.length) el("saved").append(node("a", "Explore markets to build your watchlist →", "explore"));
}

function showComparison() {
  const id = location.hash.slice("#compare/".length);
  const target = index.get(id);
  const others = markets.filter(m => watched.has(m.id) && m !== target);
  const cards = el("comparison");
  cards.replaceChildren();
  function add(m, label) {
    const card = row(m, true);
    card.prepend(node("strong", label));
    cards.append(card);
  }
  if (target) add(target, "Selected market");
  for (const m of others) add(m, "Watchlist");
  const missing = id && !target ? "Selected market unavailable in this run. " : "";
  el("guidance").textContent = missing + (cards.childElementCount < 2
    ? "Watch " + (cards.childElementCount ? "another market" : "two markets") + " to compare availability."
    : "");
}

function filter() {
  const query = el("query").value.trim().toLowerCase();
  const found = markets.filter(m =>
    (m.name + " " + m.id).toLowerCase().includes(query) &&
    ["model", "level", "completeness", "status"].every(k => !el(k).value || m[k] === el(k).value) &&
    (!el("only").checked || watched.has(m.id)));
  el("count").textContent = found.length + " of " + markets.length + " markets";
  el("results").replaceChildren(...found.map(m => row(m)));
}

function reset() {
  lastQuery = "";
  for (const id of ["model", "level", "completeness", "status", "query"]) el(id).value = "";
  el("only").checked = false;
}
el("clear").onclick = () => { reset(); filter(); };
document.querySelector(".filters").onchange = filter;
el("query").oninput = () => {
  if (el("explore").hidden) {
    const text = el("query").value;
    reset();
    el("query").value = text;
    location.hash = "explore";
  } else filter();
};
el("precision").onchange = e => document.body.classList.toggle("exact", e.target.checked);

let lastQuery = "";
function route() {
  if (!el("explore").hidden) lastQuery = el("query").value;
  const hash = location.hash.slice(1);
  const market = index.get(hash);
  const comparing = hash === "compare" || hash.startsWith("compare/");
  const view = comparing ? "compare" : market ? "detail" : hash === "explore" ? "explore" : "home";
  for (const id of ["home", "explore", "detail", "compare"]) el(id).hidden = id !== view;
  el("geography").open = false;
  el("page").replaceChildren();
  el("query").value = view === "explore" ? el("query").value || lastQuery : "";
  if (market) {
    const related = markets.filter(m => m.id === market.parent || m.parent === market.id);
    el("context").replaceChildren(row(market), node("a", "Compare availability with watchlist", "compare/" + market.id));
    const family = node("details", "");
    family.append(node("summary", "Verified Redfin relationships · " + related.length), ...related.map(link));
    el("context").append(family);
    // Only the escaped, server-rendered C.2 fragment is interpreted as HTML.
    el("page").innerHTML = market.page;
  } else if (view === "explore") filter();
  else if (comparing) showComparison();
  else showSaved();
  if (hash === "watch") el("watch").scrollIntoView();
  else window.scrollTo(0, 0);
}
window.onhashchange = route;
route();
