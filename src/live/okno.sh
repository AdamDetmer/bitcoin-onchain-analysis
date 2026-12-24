#!/usr/bin/env bash
# Czy ten przebieg Actions ma liczyć prognozę? Wypisuje start=tak albo start=nie (powód na stderr).
# Użycie: bash src/live/okno.sh <schedule|workflow_dispatch> [HHMM RRRR-MM-DD]   (godzina i data UTC - tylko do testów)
# workflow_dispatch = ręcznie albo budzik (src/live/budzik_google.gs): liczy o każdej porze, ale nie drugi raz tego samego dnia.
event="$1"; hm="${2:-$(date -u +%H%M)}"; day="${3:-$(date -u +%F)}"
ledger="${LEDGER:-reports/live/ledger.jsonl}"
t=$((10#$hm))
if grep -q "\"date\": \"$day\"" "$ledger"; then echo "start=nie"; echo "prognoza na $day już jest" >&2
elif [ "$event" != "schedule" ]; then echo "start=tak"; echo "uruchomienie ręczne lub budzik" >&2
elif [ "$t" -lt 5 ] || [ "$t" -gt 245 ]; then echo "start=nie"; echo "$hm UTC: poza oknem 00:05-02:45" >&2
else echo "start=tak"; echo "$hm UTC: w oknie, brak prognozy na $day" >&2; fi
