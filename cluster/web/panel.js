"use strict";

const byId = id => document.getElementById(id);
const labels = {
  waiting: "Ожидает подключения", online: "На связи", unreachable: "Нет ответа",
  offline: "Отключён", running: "Готова", starting: "Запуск", unknown: "Нет данных",
};

function node(tag, value) {
  const item = document.createElement(tag);
  if (value !== undefined) item.textContent = value;
  return item;
}

function duration(seconds) {
  if (seconds === null) return "—";
  if (seconds === 0) return "‹ 0,1 с";
  if (seconds < 60) return seconds + " с";
  if (seconds < 3600) return Math.floor(seconds / 60) + " мин " + seconds % 60 + " с";
  return Math.floor(seconds / 3600) + " ч " + Math.floor(seconds / 60) % 60 + " мин";
}

function render(status) {
  byId("replicas").textContent = status.healthy + " / " + status.target;
  byId("hosts").textContent = status.nodes.filter(host => host.state === "online").length + " / " + status.nodes.length;
  byId("inflight").textContent = status.inflight;
  byId("recovery").textContent = duration(status.last_recovery_s);
  byId("mode").textContent = status.automatic ? "Автомасштабирование включено" : "Ручной режим";
  byId("target").max = status.maximum;

  byId("nodes").replaceChildren(...status.nodes.map(host => {
    const card = node("article");
    card.className = "host " + host.state;
    card.append(node("h3", host.name), node("p", labels[host.state]));
    for (const replica of host.replicas) {
      const row = node("div", replica.id);
      row.className = "replica";
      row.append(node("small", labels[replica.state] +
        (replica.state === "unknown" ? "" : " · " + duration(replica.uptime_s))));
      card.append(row);
    }
    return card;
  }));

  byId("events").replaceChildren(...status.events.map(event => {
    const row = node("li");
    row.dataset.kind = event.kind;
    const time = node("time", new Date(event.at * 1000).toLocaleTimeString("ru-RU"));
    time.dateTime = new Date(event.at * 1000).toISOString();
    row.append(time, node("strong", event.title), node("small", event.detail));
    return row;
  }));
}

async function refresh() {
  try {
    const response = await fetch("/status", {cache: "no-store"});
    if (!response.ok) throw new Error();
    render(await response.json());
    const time = new Date().toLocaleTimeString("ru-RU");
    byId("connection").textContent = "На связи · " + time;
  } catch {
    byId("connection").textContent = "Нет связи с контроллером. Повторяем подключение.";
  } finally {
    setTimeout(refresh, 1500);
  }
}

byId("probe").addEventListener("click", async () => {
  const button = byId("probe");
  const route = byId("route");
  const summary = byId("route-summary");
  button.disabled = true;
  route.replaceChildren();
  summary.textContent = "Отправляем запросы…";
  const replicas = new Set();
  let passed = 0;
  try {
    for (let index = 0; index < 6; index += 1) {
      const started = performance.now();
      const response = await fetch("/work", {cache: "no-store"});
      if (!response.ok) throw new Error();
      const reply = await response.json();
      replicas.add(reply.replica);
      passed += 1;
      const item = node("li", reply.node);
      item.append(node("small", reply.replica), node("small", Math.round(performance.now() - started) + " мс"));
      route.append(item);
    }
    summary.textContent = "Разных реплик — " + replicas.size + " · запросов " + passed;
  } catch {
    summary.textContent = "Ответов получено: " + passed + " из 6. Проверьте состояние узлов и повторите.";
  } finally {
    button.disabled = false;
  }
});

byId("scale").addEventListener("submit", async event => {
  event.preventDefault();
  const result = byId("scale-result");
  const token = byId("token");
  try {
    const response = await fetch("/scale", {
      method: "PUT",
      headers: {"Content-Type": "application/json", "Authorization": "Bearer " + token.value.trim()},
      body: JSON.stringify({replicas: Number(byId("target").value), automatic: byId("automatic").checked}),
    });
    if (response.status === 401) throw new Error("Проверьте токен оператора.");
    if (!response.ok) throw new Error("Проверьте допустимое количество реплик.");
    const data = await response.json();
    result.textContent = "Задано реплик: " + data.target + ".";
    token.value = "";
  } catch (error) {
    result.textContent = error.message || "Контроллер недоступен.";
  }
});

refresh();
