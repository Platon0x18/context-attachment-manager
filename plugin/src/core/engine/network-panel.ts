import { readFileSync } from "node:fs";
import { join } from "node:path";
import type { SetupTrace } from "./upstream.ts";

type Row = { trace: SetupTrace; time: number; duration?: number; status?: number; result?: string };
export function networkPanel(root: string) {
  const rows = new Map<number, Row>();
  let budget = 8000;
  try {
    const value = Number(readFileSync(join(root,"connect-budget-ms"),"utf8"));
    if (Number.isInteger(value) && value >= 1000 && value <= 60000) budget = value;
  } catch { /* default */ }
  return {
    budget,
    start(id: number, trace: SetupTrace) {
      rows.set(id,{trace,time:Date.now()});
      if (rows.size > 80) rows.delete(rows.keys().next().value!);
    },
    end(id: number, status: number, error?: string) {
      const r = rows.get(id);
      if (!r) return;
      r.duration = Date.now()-r.time;
      r.status = status;
      r.result = error === "cam_request_in_progress" ? "Запрос уже выполняется" :
        !r.trace.attempts ? "Повтор остановлен" : error === "cam_not_delivered" ? "Не доставлено" :
        error === "cam_outcome_unknown" ? "Исход неизвестен" : error === "cam_missing_completion" ? "Нет финала SSE" :
        error === "client closed before the response ended" && status === 200 &&
        (r.trace.proof === "terminal" || r.trace.proof === "no-call" || r.trace.proof === "compaction") ?
          "Клиент закрыл поток после финала" :
        error ? "Прервано" : status >= 400 ? "Ошибка сервиса" : r.trace.attempts > 1 ? "Связь восстановлена" : "Готово";
    },
    html() {
      const recent = [...rows.values()].reverse();
      const issues = recent.slice(0,10).filter(r=>r.trace.lastFailure || r.result && r.result !== "Готово" && r.result !== "Клиент закрыл поток после финала").length;
      let progress = "Нет контрольных точек";
      try {
        const {done,total,state} = JSON.parse(readFileSync(join(root,"job-progress.json"),"utf8"));
        if (Number.isSafeInteger(done) && Number.isSafeInteger(total) && done >= 0 && total >= done &&
            ["running","waiting","paused","done","recovering"].includes(state)) {
          progress = `${done} / ${total} · ${state}`;
        }
      } catch { /* optional */ }
      const table = recent.map(r=>{
        const t = r.trace;
        const speed = t.writeMs && t.sentBytes ? (t.sentBytes*1000/1048576/t.writeMs).toFixed(2) : "—";
        const choice = t.choice==="dedicated" ? "отдельное соединение" : t.choice==="image" ? "изображение" : t.choice==="size" ? "размер" : t.choice==="cooldown" ? "пауза H2" : "";
        const where = t.failedAt ?? t.phase ?? "—";
        return `<tr><td>${new Date(r.time).toISOString().slice(11,19)}</td><td>${t.proxy ? "Прокси" : "Прямой"}</td>
          <td>${t.protocol ?? "—"} ${choice}</td><td>${t.sentBytes ? (t.sentBytes/1048576).toFixed(2) : "—"}</td><td>${speed}</td>
          <td>${where} ${t.lastFailure ?? ""}</td><td>${t.attempts}</td><td>${r.duration ?? Date.now()-r.time}</td>
          <td>${r.status || "—"}</td><td>${r.result ?? (t.stage==="connect"?"Подключение":"В работе")}</td></tr>`;
      }).join("");
      return `<!doctype html><html lang="ru"><meta charset="utf-8"><meta http-equiv="refresh" content="3">
      <meta name="viewport" content="width=device-width,initial-scale=1"><title>CAM · Сеть</title>
      <style>body{background:#101925;color:#e1ebf4;max-width:1080px;margin:5vh auto;padding:0 20px;font:15px system-ui}
      h1{font-size:30px}b{color:#74ddc6}p{line-height:1.7;color:#bdcde0}strong{color:#ffcb80}
      div{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;font-variant-numeric:tabular-nums}
      th,td{border-bottom:1px solid #304052;text-align:left;padding:12px 9px}th{color:#94b6d4}</style>
      <h1>CAM · Сеть и восстановление</h1><p>Последняя задача &nbsp; <b>${progress}</b> &nbsp; · &nbsp; Ожидание связи до ${budget/1000} с</p>
      <p>${issues>=2?"<strong>Нестабильная связь или прерывания</strong> · ":""}Событий с ошибками или повторами среди последних ${Math.min(10,recent.length)} запросов — ${issues}</p>
      <p>Каждая строка — обращение Codex к CAM. Этап показывает последнее место сбоя или текущую фазу связи с сервером. Прямой маршрут означает отсутствие HTTP-прокси в CAM. VPN при этом может работать.</p>
      <div><table><thead><tr><th>UTC</th><th>Маршрут</th><th>Протокол</th><th>МиБ</th><th>МиБ/с</th><th>Этап</th><th>Попыток</th><th>мс</th><th>HTTP сервера</th><th>Результат</th></tr></thead><tbody>${table}</tbody></table></div>
      <p>Скорость измеряется до окончания локальной записи тела запроса. Подтверждение доставки учитывается отдельно.</p><p>DNS · поиск адреса &nbsp; TCP · соединение &nbsp; CONNECT · туннель прокси &nbsp; TLS · защищённый канал &nbsp; request · отправка или ожидание заголовков &nbsp; stream · ответ</p></html>`;
    },
  };
}
