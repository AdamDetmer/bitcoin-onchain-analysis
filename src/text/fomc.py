"""Komunikaty FOMC (decyzje Fedu w sprawie stóp procentowych) od 2012 roku.

Pełne teksty komunikatów ze strony federalreserve.gov - korpus do analizy
tonu Fedu (jastrzębi/gołębi) w kolejnym etapie (model z "Trillion Dollar Words",
Shah i in., 2023) oraz lista dat decyzji do event study.

Źródła list komunikatów: strony historyczne fomchistorical<ROK>.htm (do ok. 5 lat
wstecz od bieżącego roku) i bieżący kalendarz fomccalendars.htm. Komunikaty
nadzwyczajne (np. marzec 2020) są oznaczone jako unscheduled = True, jeśli nie
wypadają w dniu zaplanowanego posiedzenia.

Uruchomienie z katalogu głównego repo (ok. 2 min):
    python -m src.text.fomc
"""
import os
import re
import time
from datetime import date

import pandas as pd
import requests
from bs4 import BeautifulSoup

BASE = "https://www.federalreserve.gov"
# federalreserve.gov prosi o identyfikację automatycznych klientów
HEADERS = {"User-Agent": "bitcoin-onchain-analysis/0.1 (master thesis research; python-requests)"}
OUT_PATH = os.path.join("data", "raw", "text", "fomc_statements.parquet")
LINK = re.compile(r'href="(/newsevents/pressreleases/monetary(\d{8})a\.htm)"')
START_YEAR = 2012
# komunikaty Fed, które nie są planową decyzją o 14:00 ET
OTHER_STATEMENTS = {
    "2019-10-11",                                              # komunikat techniczny o rezerwach
    "2020-03-03", "2020-03-15", "2020-03-23", "2020-03-31",    # decyzje nadzwyczajne z początku pandemii
    "2020-08-27", "2025-08-22",                                # zmiany strategii długookresowej
}
PAUSE_S = 1.0


def _get(url: str) -> str:
    for attempt in range(1, 6):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=60)
            if resp.status_code < 500:
                resp.raise_for_status()
                resp.encoding = "utf-8"   # strona nie deklaruje kodowania w nagłówku: bez tego "10–2" -> "10 â 2"
                time.sleep(PAUSE_S)
                return resp.text
        except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
            pass
        time.sleep(10 * attempt)
    raise RuntimeError(f"Nie udało się pobrać {url}")


def statement_links() -> dict[str, str]:
    """data (RRRRMMDD) -> ścieżka komunikatu, z kalendarza bieżącego i stron historycznych."""
    pages = [f"{BASE}/monetarypolicy/fomccalendars.htm"]
    pages += [f"{BASE}/monetarypolicy/fomchistorical{y}.htm" for y in range(START_YEAR, date.today().year)]
    links = {}
    for url in pages:
        try:
            html = _get(url)
        except (RuntimeError, requests.HTTPError):
            continue                      # rok jeszcze bez strony historycznej - jest w kalendarzu bieżącym
        for path, day in LINK.findall(html):
            if int(day[:4]) >= START_YEAR:
                links[day] = path
    return dict(sorted(links.items()))


def statement_text(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    article = soup.find("div", id="article") or soup
    # pierwszy blok col-sm-8 to nagłówek (data, tytuł); treść to blok bez klasy "heading"
    blocks = [d for d in article.find_all("div", class_="col-sm-8") if "heading" not in d.get("class", [])]
    body = max(blocks, key=lambda d: len(d.get_text()), default=article)
    paragraphs = [p.get_text(" ", strip=True) for p in body.find_all("p")]
    text = "\n".join(p for p in paragraphs if p)
    # stopka (głosujący, kontakt dla mediów, nota wdrożeniowa) nie jest częścią oceny gospodarki
    footer = (r"\n(?:Voting for (?:the|this) (?:FOMC )?(?:monetary policy )?action"
              r"|For media inquiries|Implementation Note issued)")
    return re.split(footer, text)[0].strip()


def fetch_fomc() -> pd.DataFrame:
    links = statement_links()
    known = {}
    if os.path.exists(OUT_PATH):                       # przy odświeżaniu pobieramy tylko nowe komunikaty
        old = pd.read_parquet(OUT_PATH)
        known = dict(zip(old["url"], old["text"]))
    rows = []
    for day, path in links.items():
        text = known.get(BASE + path) or statement_text(_get(BASE + path))
        rows.append({"date": pd.to_datetime(day), "url": BASE + path, "text": text, "words": len(text.split())})
        if BASE + path not in known:
            print(f"FOMC {day}: {rows[-1]['words']} słów")
    df = pd.DataFrame(rows)
    return mark_unscheduled(df)


def mark_unscheduled(df: pd.DataFrame) -> pd.DataFrame:
    """unscheduled = True dla komunikatów, które nie są planową decyzją o 14:00 ET. Planowych decyzji jest 8 w roku (w 2020 r. 7: marcową zastąpiło cięcie z 15.03).

    Do 31.12.2026 stała tu reguła "mniej niż 21 dni od poprzedniego komunikatu". Myliła się w obie strony: przepuszczała cztery komunikaty spoza posiedzeń
    (m.in. nadzwyczajne cięcie z 3.03.2020), a odrzucała planowe decyzje z 30.10.2019 i 16.09.2020, bo wypadły niedługo po nich."""
    df["unscheduled"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d").isin(OTHER_STATEMENTS)
    per_year = df[~df["unscheduled"]].groupby(pd.to_datetime(df["date"]).dt.year).size()
    for year, n in per_year.items():
        if year < date.today().year and n != (7 if year == 2020 else 8):
            raise ValueError(f"{year}: {n} planowych decyzji zamiast 8; sprawdź kalendarz Fed i listę OTHER_STATEMENTS")
    return df


def main() -> None:
    df = fetch_fomc()
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    df.to_parquet(OUT_PATH, index=False)
    print(f"Zapisano {len(df)} komunikatów ({df['date'].min():%Y-%m-%d} - {df['date'].max():%Y-%m-%d}), "
          f"w tym {df['unscheduled'].sum()} poza rytmem posiedzeń -> {OUT_PATH}")


if __name__ == "__main__":
    main()
