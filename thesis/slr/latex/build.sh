#!/usr/bin/env bash
# Kompilacja przeglądu literatury (jak script.sh z pracy inżynierskiej).
# Z Windows:  wsl -e bash -lc "cd /mnt/c/.../thesis/slr/latex && bash build.sh"
set -e
doc="${1:-main}"   # np. bash build.sh wstep_i_art1
outdir="out"
mkdir -p "$outdir"
echo "[1/4] pdflatex"; pdflatex -interaction=nonstopmode -halt-on-error -output-directory="$outdir" "$doc" >/dev/null
echo "[2/4] bibtex";   (cd "$outdir" && BIBINPUTS=..: BSTINPUTS=..: bibtex "$doc" >/dev/null)
echo "[3/4] pdflatex"; pdflatex -interaction=nonstopmode -halt-on-error -output-directory="$outdir" "$doc" >/dev/null
echo "[4/4] pdflatex"; pdflatex -interaction=nonstopmode -halt-on-error -output-directory="$outdir" "$doc" >/dev/null
echo "Gotowe: $outdir/$doc.pdf"
