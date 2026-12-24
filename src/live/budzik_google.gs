// Budzik dla prognoz na żywo (Google Apps Script, script.google.com, Twoje konto Google).
// Po co: cron GitHuba spóźnia się o wiele godzin i pomija przebiegi (22-23.12.2026), a prognoza musi powstać
// przed 03:00 UTC. Uruchomienie przez API GitHuba (workflow_dispatch) nie korzysta z harmonogramu GitHuba.
//
// Token: fine-grained, tylko repo btc-live-forecast, uprawnienie Actions: Read and write.
// Wpisz go w Ustawieniach projektu -> Właściwości skryptu jako GH_TOKEN. Nigdy nie wklejaj go do kodu.
// Potem uruchom raz funkcję ustaw().

const REPO = "kuball1000/btc-live-forecast";
const WORKFLOW = "live_forecast.yml";

function budzik() {
  const token = PropertiesService.getScriptProperties().getProperty("GH_TOKEN");
  if (!token) throw new Error("Brak właściwości skryptu GH_TOKEN");
  const res = UrlFetchApp.fetch(`https://api.github.com/repos/${REPO}/actions/workflows/${WORKFLOW}/dispatches`, {
    method: "post",
    contentType: "application/json",
    headers: { Authorization: `Bearer ${token.trim()}`, Accept: "application/vnd.github+json" },
    payload: JSON.stringify({ ref: "main" }),
    muteHttpExceptions: true,
  });
  const code = res.getResponseCode();
  if (code < 200 || code > 299) throw new Error(`GitHub odpowiedział ${code}: ${res.getContentText().slice(0, 300)}`);
  console.log("Uruchomiono prognozę na GitHubie");
}

// Dwa budziki na dobę, w czasie UTC (Google trzyma się godziny z dokładnością do ok. 15 minut).
// Drugi to zapas: jeśli prognoza już jest, przebieg kończy się po kilku sekundach.
function ustaw() {
  ScriptApp.getProjectTriggers().filter((t) => t.getHandlerFunction() === "budzik").forEach((t) => ScriptApp.deleteTrigger(t));
  for (const godzina of [0, 1]) {
    ScriptApp.newTrigger("budzik").timeBased().everyDays(1).atHour(godzina).nearMinute(30).inTimezone("Etc/UTC").create();
  }
  console.log("Ustawiono budziki: ok. 00:30 i 01:30 UTC");
}
