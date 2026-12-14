"""Pobieranie wybranych plików ze zrzutów Reddita (Academic Torrents) - tylko nasze subreddity.

Zrzuty "Subreddit comments/submissions 2005-06 to 2024-12" (Pushshift + arctic_shift, przygotowane
przez u/Watchful1) zawierają osobny plik .zst dla każdego z 40 tys. największych subredditów.
Torrent ma kilka TB, ale klient pobiera tylko zaznaczone pliki: posty (submissions) i komentarze
(comments) z r/Bitcoin, r/CryptoCurrency i r/BitcoinMarkets.

Strona academictorrents.com blokuje automaty, więc plik .torrent (albo link magnet) pobiera się
ręcznie w przeglądarce i podaje skryptowi:
    python -m src.text.reddit_torrent --torrent C:\\Users\\...\\Downloads\\reddit.torrent
    python -m src.text.reddit_torrent --magnet "magnet:?xt=urn:btih:..."
Opcja --list pokazuje tylko, które pliki zostałyby pobrane i ile ważą.

Po pobraniu udostępnianie (seed) trwa jeszcze --seed-minutes (domyślnie 30), z limitem wysyłania,
po czym klient się zamyka. Pobieranie można przerwać i wznowić - libtorrent sprawdza, co już jest.
Dalej: python -m src.text.reddit_dumps (wczytanie .zst do plików miesięcznych).
"""
import argparse
import os
import time

import libtorrent as lt

OUT_DIR = os.path.join("data", "raw", "text", "reddit_dumps")
SUBREDDITS = ["Bitcoin", "CryptoCurrency", "BitcoinMarkets"]
UPLOAD_LIMIT = 1_000_000          # B/s - nie zapychamy łącza wysyłaniem


def _wanted(path: str, subs: list[str]) -> bool:
    name = os.path.basename(path)
    return any(name in (f"{s}_submissions.zst", f"{s}_comments.zst") for s in subs)


def _session() -> lt.session:
    return lt.session({"listen_interfaces": "0.0.0.0:6881", "upload_rate_limit": UPLOAD_LIMIT,
                       "alert_mask": lt.alert.category_t.error_notification})


def _metadata(ses: lt.session, args) -> lt.add_torrent_params:
    if args.torrent:
        params = lt.add_torrent_params()
        params.ti = lt.torrent_info(args.torrent)
        return params
    params = lt.parse_magnet_uri(args.magnet)
    print("Pobieram metadane torrenta z sieci (może potrwać kilka minut)...")
    params.save_path = OUT_DIR
    params.flags |= lt.torrent_flags.upload_mode          # bez pobierania danych, tylko metadane
    h = ses.add_torrent(params)
    while not h.status().has_metadata:
        time.sleep(2)
    ti = h.torrent_file()
    ses.remove_torrent(h)
    params = lt.add_torrent_params()
    params.ti = ti
    return params


def main() -> None:
    parser = argparse.ArgumentParser(description="Zrzuty Reddita z Academic Torrents - wybrane subreddity")
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--torrent", help="ścieżka do pliku .torrent")
    src.add_argument("--magnet", help="link magnet")
    parser.add_argument("--subreddits", nargs="+", default=SUBREDDITS)
    parser.add_argument("--list", action="store_true", help="pokaż wybrane pliki i zakończ")
    parser.add_argument("--seed-minutes", type=int, default=30)
    args = parser.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    ses = _session()
    params = _metadata(ses, args)
    fs = params.ti.files()
    priorities, chosen = [], []
    for i in range(fs.num_files()):
        keep = _wanted(fs.file_path(i), args.subreddits)
        priorities.append(4 if keep else 0)
        if keep:
            chosen.append((fs.file_path(i), fs.file_size(i)))
    if not chosen:
        raise SystemExit("W torrencie nie ma plików dla wybranych subredditów - czy to właściwy torrent?")
    total = sum(s for _, s in chosen)
    print(f"Torrent: {params.ti.name()} ({fs.num_files()} plików, {params.ti.total_size() / 1e12:.2f} TB)")
    for p, s in sorted(chosen):
        print(f"  {p}  {s / 1e9:.2f} GB")
    print(f"Do pobrania: {total / 1e9:.1f} GB")
    if args.list:
        return

    params.save_path = OUT_DIR
    params.file_priorities = priorities
    h = ses.add_torrent(params)
    last = 0.0
    while True:
        st = h.status()
        done = st.total_wanted_done / max(st.total_wanted, 1)
        if time.time() - last > 60:
            print(f"{done:6.1%}  pobieranie {st.download_rate / 1e6:5.1f} MB/s  peery {st.num_peers}  "
                  f"stan {st.state}", flush=True)
            last = time.time()
        if st.total_wanted_done >= st.total_wanted and st.total_wanted > 0:
            break
        time.sleep(5)
    print(f"Pobrano {total / 1e9:.1f} GB -> {OUT_DIR}. Udostępniam jeszcze {args.seed_minutes} min.")
    time.sleep(60 * args.seed_minutes)
    ses.remove_torrent(h)
    print("Koniec. Dalej: python -m src.text.reddit_dumps")


if __name__ == "__main__":
    main()
