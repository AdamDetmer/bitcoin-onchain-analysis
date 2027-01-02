# Akapit do wstępu: dlaczego ryzyko, a nie cena

Wersja robocza z 2.01.2027.

## Tekst

Najczęstsze pytanie o Bitcoina brzmi: ile będzie kosztował? W tej pracy pytamy o coś innego: jak bardzo może jutro stracić i czy zachowanie uczestników rynku pozwala to przewidzieć. Powody są dwa. Po pierwsze, zwroty trudno przewidywać. Liu i Tsyvinski (2021) stwierdzili, że wcześniejsze zwroty i uwaga inwestorów zapowiadają przyszłe zwroty kryptowalut, ale gdy Wei i in. (2023) sprawdzili 7846 reguł analizy technicznej i 59 czynników fundamentalnych z kontrolą liczby prób, rzeczywistą zyskowność także poza próbą wykazały tylko dwa wskaźniki. Po drugie, zmienność jest znacznie bardziej przewidywalna niż zwroty. Bitcoin przechodzi między reżimami spokoju i burzy, a modele, które to uwzględniają, lepiej prognozują wartość zagrożoną (Ardia i in., 2019). Informację o przyszłej zmienności niosą też ceny opcji: połączenie zmienności implikowanej z modelami szeregów czasowych daje najdokładniejsze prognozy w każdym badanym horyzoncie (Hoang i Baur, 2020). Nie ma jednak jednego najlepszego modelu. Dla Bitcoina żadna metoda prognozowania VaR i ES nie wygrywa ze wszystkimi innymi (Trucíos i Taylor, 2023), a ranking modeli zmienności i przydatność sentymentu zmieniają się między okresami spokojnymi i kryzysami (Wafi i in., 2026). Dlatego zamiast szukać kolejnego, bardziej złożonego modelu, pytamy o informację: czy nastroje i zachowania tłumu, wielorybów i instytucji, a zwłaszcza niezgoda między nimi, poprawiają prognozy ryzyka ponad to, co wiadomo już z cen i opcji. Odpowiedzi szukamy wyłącznie poza próbą.

## Źródła i co dokładnie z nich bierzemy

| Praca | Na czym opiera się zdanie | Jak sprawdzone |
|---|---|---|
| Liu i Tsyvinski (2021), *The Review of Financial Studies* 34(6), [DOI 10.1093/rfs/hhaa113](https://doi.org/10.1093/rfs/hhaa113) | momentum i uwaga inwestorów przewidują zwroty | omówiona w naszym przeglądzie na podstawie wersji roboczej |
| Wei, Kyriakou, Sermpinis i Stasinakis (2023), *International Journal of Finance & Economics* 29(4), 4073–4104, [DOI 10.1002/ijfe.2863](https://doi.org/10.1002/ijfe.2863) | 7846 reguł i 59 czynników, 12 kryptowalut; zyskowne w próbie i poza nią tylko krótkoterminowy stosunek średnich kroczących i Hashrate Index | streszczenie i początek tekstu ([wersja otwarta](https://eprints.gla.ac.uk/302711/1/302711.pdf)) |
| Ardia, Bluteau i Rüede (2019), *Finance Research Letters* 29, 266–271, [DOI 10.1016/j.frl.2018.08.009](https://doi.org/10.1016/j.frl.2018.08.009) | reżimy w zmienności i lepszy VaR | omówiona w naszym przeglądzie |
| Hoang i Baur (2020), *Journal of Futures Markets* 40(10), 1584–1602, [DOI 10.1002/fut.22144](https://doi.org/10.1002/fut.22144) | połączenie zmienności implikowanej z modelami najlepsze w każdym horyzoncie; sama zmienność implikowana przegrywa przy 1 dniu, a wygrywa przy 7, 10 i 15 dniach | [streszczenie](https://ideas.repec.org/a/wly/jfutmk/v40y2020i10p1584-1602.html) |
| Trucíos i Taylor (2023), *Journal of Forecasting* 42(4), 989–1007, [DOI 10.1002/for.2929](https://doi.org/10.1002/for.2929) | dla Bitcoina brak jednej najlepszej metody VaR i ES | streszczenie [wersji autorskiej](https://users.ox.ac.uk/~mast0315/ImprovingCrypto_JF.pdf) |
| Wafi, El-Halaby i Aboul-Dahab (2026), *Digital Finance* 8(4), 63, [DOI 10.1007/s42521-026-00229-9](https://doi.org/10.1007/s42521-026-00229-9) | inny najlepszy model w spokoju i w każdym z trzech kryzysów; w kryzysach wygrywają hybrydy z sentymentem | streszczenie |

Zdanie „zmienność jest znacznie bardziej przewidywalna niż zwroty” nie ma tu osobnego cytowania. Wspierają je nasze wyniki (notebook 04: kierunku ceny nie przewidujemy, zmienność tak), ale we wstępie warto dodać klasyczne źródło z przeglądu. Przed złożeniem pracy trzeba przeczytać w całości prace sprawdzone tylko ze streszczeń.

## Wpisy do bibliografii

```bibtex
@article{wei2023,
  author  = {Wei, Mingzhe and Kyriakou, Ioannis and Sermpinis, Georgios and Stasinakis, Charalampos},
  title   = {Cryptocurrencies and {Lucky Factors}: The value of technical and fundamental analysis},
  journal = {International Journal of Finance \& Economics},
  year    = {2023}, volume = {29}, number = {4}, pages = {4073--4104}, doi = {10.1002/ijfe.2863}
}
@article{hoang2020,
  author  = {Hoang, Lai T. and Baur, Dirk G.},
  title   = {Forecasting bitcoin volatility: Evidence from the options market},
  journal = {Journal of Futures Markets},
  year    = {2020}, volume = {40}, number = {10}, pages = {1584--1602}, doi = {10.1002/fut.22144}
}
@article{trucios2023,
  author  = {Truc{\'i}os, Carlos and Taylor, James W.},
  title   = {A comparison of methods for forecasting value at risk and expected shortfall of cryptocurrencies},
  journal = {Journal of Forecasting},
  year    = {2023}, volume = {42}, number = {4}, pages = {989--1007}, doi = {10.1002/for.2929}
}
@article{wafi2026,
  author  = {Wafi, Ahmed S. and El-Halaby, Sherif and Aboul-Dahab, Sameh Abd-ElMaksoud},
  title   = {Regime-dependent bitcoin volatility forecasting under alternative information sets: evidence from econometric, deep learning, and hybrid models},
  journal = {Digital Finance},
  year    = {2026}, volume = {8}, number = {4}, pages = {63}, doi = {10.1007/s42521-026-00229-9}
}
```
