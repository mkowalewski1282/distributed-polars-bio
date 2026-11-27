# Etap 5 — Ballista: indeks budowany raz, równy podział, bez shuffle (projekt)

Data: 2026-11-27 · Status: do akceptacji · Repozytoria: `ballista-genomics` (main 8be5473),
`genomics-engines-bench` (main 9b92f7f), dokumenty robocze w `distributed-polars-bio`.
Sail jest poza zakresem tego etapu (osobny etap, ten sam wzorzec).

## 1. Cel i uzasadnienie

Przebudować integrację Ballisty tak, żeby rozproszone operacje przedziałowe działały według
jednego wzorca:

1. **Indeks powstaje raz**, z wejścia indeksowanego (w overlap: mniejszego), i trafia do
   wszystkich executorów.
2. **Większe wejście jest dzielone na równe części według rozmiaru** (liczby wierszy), nie
   według chromosomu, i każda część jest czytana **strumieniowo**.
3. **Węzły nie wymieniają danych** aż do złożenia wyniku na końcu.
4. **Bez zbędnych kopii Arrow** i **bez materializowania całych zbiorów**.

To nie jest kopia polars-bio: część elementów jest podobna (indeks współdzielony przez
referencję, strumień po stronie sondującej), część z natury inna, bo dane i obliczenia są
rozdzielone między procesy/maszyny.

Uzasadnienie: obecny podział pracy jest nieoptymalny (sekcja 2), a aspekt naukowy pracy to
wydajna implementacja, dobór algorytmów i rzetelne benchmarki.

## 2. Stan obecny (diagnoza)

Potwierdzone w kodzie i w pomiarach diagnostycznych z 27.11.2026 (EXPLAIN ANALYZE; Apple M3 Max,
64 GB; P = liczba executorów po 1 slocie):

| Operacja | Obecnie | Problem |
|---|---|---|
| overlap | `IntervalJoinExec mode=CollectLeft` (`dist_provider.rs`, `collect_left_at_planning`); strona indeksowana idzie przez etap shuffle (IPC + LZ4 na dysk), każde zadanie pobiera ją całą i buduje własny COITree | indeks budowany P razy (3-7, P=4: `build_input_rows` 4,78 mln zamiast 1,19 mln); zbędny zapis na dysk i kompresja; indeksowane jest zawsze df2, także gdy większe (7-8: ex-rna, 9,9 mln) |
| nearest, coverage | scheduler wczytuje całe df2, skleja (`concat_batches`), wkleja do planu każdego zadania jako IPC (`codec_io.rs`, `bio_phys_codec.rs`, `coverage_node.rs`); strażnik rozmiaru robi wyrzucane kodowanie (`broadcast.rs`) | indeks budowany w każdym zadaniu; kopie: zbieranie, sklejanie, kodowanie ×(1 + zadania), `bytes.to_vec()` + dekodowanie; twardy limit gRPC; nearest buduje dodatkowo nieużywany indeks w schedulerze |
| merge, subtract | `KeyPartitioned(contig)` w zvendorowanych `MergeExec`/`SubtractExec` (`merge.rs:155`, `subtract.rs:208`) → shuffle po chromosomie | równoległość ≤ liczba chromosomów, nierówne obciążenie (chr19 = 36% zbioru 5); pełne zebranie partycji do `Vec<(i64,i64)>` per chromosom |
| wynik | zawsze zapisywany na dyski executorów (IPC + LZ4); klient pobiera części po zakończeniu zadania, po kolei; przy wysyłce executor dekoduje plik i ponownie kompresuje LZ4 (wpisane na sztywno w `flight_service.rs`) | overlap 7-8 (307 mln wierszy ≈ 15 GB Arrow), P=8: obliczenia 4,8 s, dostarczenie do 50 s |
| pomiar | `bench_client` i runner polars-bio trzymają cały wynik w pamięci klienta, suma kontrolna po zatrzymaniu zegara | duże scenariusze nie mieszczą się w pamięci; polars-bio „stream” (liczenie wierszy) jest jedynym odniesieniem, które nie przenosi wyniku |

Dane wejściowe (databio-8p z polars-bio-bench): każdy zbiór to 8 plików Parquet o równej liczbie
wierszy, **po jednej grupie wierszy (row group) na plik**, z indeksem stron (offset + column
index, zapis parquet-mr). Pliki **nie są posortowane** — każdy zawiera wszystkie chromosomy
w losowej kolejności.

## 3. Cele, nie-cele, anty-cele

**Cele**
- Wzorzec z sekcji 1 dla pięciu operacji: overlap, nearest, coverage, subtract, merge.
- Dwa tryby indeksu za przełącznikiem, oba mierzone: `shared` (raz i przekazany) i `local`
  (każdy executor buduje sam).
- Tryb wyniku A (liczba wierszy + suma kontrolna przy danych) w Balliście i polars-bio.
- Seria pomiarowa na scenariuszach z polars-bio-bench (sekcja 6.8).
- Audyt kopii Arrow dla nowego kodu, z tabelą przejść w dokumentacji technicznej.

**Nie-cele**
- Sail (osobny etap).
- Wiele maszyn (adresy 127.0.0.1/localhost w `ballista_node.rs` zostają).
- Tryb wyniku B (zapis do Parquetu przez executory) i C (cały wynik strumieniowo do klienta) —
  później.
- Zmiany w polars-bio, wysyłanie łatek upstream, fork Ballisty lub DataFusion.
- Wybór mniejszej strony indeksu w nearest, coverage, subtract.

**Anty-cele** (porażka, nawet jeśli wszystko działa)
- Podział danych po chromosomie albo po zakresach genomu wymagający shuffle.
- Dane wejściowe przechodzące przez shuffle; indeks budowany w każdym zadaniu.
- Cały zbiór wejściowy zmaterializowany gdziekolwiek. Wyjątki z natury algorytmu: strona
  indeksowana (indeks i jej dane muszą być w pamięci, raz na proces) oraz 1/P zbioru w fazie 1
  merge (sortowanie tego wymaga). Większe wejście nigdy nie jest zbierane w całości.
- Dane w planie zadania.
- Benchmark, w którym silniki konsumują wynik w różny sposób.

## 4. Ograniczenia

- Ballista 55.0.0, DataFusion 55.2.0, zvendorowany `datafusion-bio-function-ranges` 0.25.0;
  integracja jako rozszerzenie (kodeki, własne węzły, własny binarny `ballista_node`), bez
  zmian w Balliście i DataFusion.
- Łatki w kodzie zvendorowanym — tylko w naszym repo, opisane w `vendor/PATCH.md` jak dotąd.
  Dochodzi zvendorowanie `coitrees` 0.4.0 (sekcja 6.3).
- Trzy repozytoria w całości po angielsku (kod, komentarze, README, commity); komunikaty
  commitów bez stopek współautorstwa.
- Maszyna walidacyjna: 7,4 GB RAM, WSL z limitem 5 GB, 4 rdzenie fizyczne (8 wątków). Runner
  CI ma 2 vCPU (testy wymagające więcej executorów są pomijane, jak dziś).
- Kernele polars-bio (COITrees, indeks nearest, sweep merge) używane wszędzie, gdzie wzorzec
  na to pozwala; świadomy wyjątek: subtract (sekcja 6.4).

## 5. Rozważane podejścia

**Skąd executory mają indeks**
- *Raz i przekazany* (`shared`) — wybrane, jako tryb domyślny.
- *Każdy executor buduje sam ze wspólnego magazynu* (`local`) — wybrane, jako drugi mierzony
  tryb. Gotowy indeks bywa większy od danych (ex-anno: indeks 65,7 MB w pamięci, Parquet ok.
  10 MB, budowa 39 ms), więc opłacalność trybu `shared` zależy od rozmiarów i wymaga pomiaru.

**Jak w trybie `shared` indeks dociera do executorów**
- *W1: plik we wspólnym magazynie* — **wybrane**. Indeks zapisany raz jako nieskompresowany plik
  Arrow, executor ładuje go raz na proces (mapowanie pamięci), zadania współdzielą przez `Arc`.
  Między etapami jedzie tylko jeden mały rekord ze ścieżką. Bez Flight, LZ4, limitu gRPC; na
  jednym hoście jedna fizyczna kopia w pamięci podręcznej systemu.
- *W2: natywny broadcast Ballisty* (etap broadcast + `ShuffleReaderExec`) — odrzucone: dysk + LZ4,
  ponowna kompresja przy pobraniu zdalnym, pobranie w każdym zadaniu zamiast raz na executor.
- *Indeks w planie zadania* (jak dziś dane w nearest/coverage) — odrzucone: kopia na zadanie,
  limit gRPC, praca w schedulerze.

**subtract**
- *(a) kernel polars-bio*: każdy executor zbiera i sortuje swoje 1/P df1 — bez strumienia.
- *(b) własny subtract strumieniowy na COITree df2* — **wybrane**: ten sam wzorzec co overlap
  (indeks + strumień), poprawność sprawdzana względem polars-bio.

**merge** (jedno wejście, brak indeksu)
- *Dwie fazy: równoległe sortowanie i sklejanie równych części, scalenie posortowanych wyników
  na końcu* — **wybrane**: jedyny wariant bez wymiany danych przed końcem; drogie sortowanie
  równolegle, faza końcowa liniowa.
- *Po chromosomie* (dziś) — odrzucone (anty-cel).
- *Po zakresach genomu z próbkowaniem* — odrzucone: wymaga shuffle.

**Tryb wyniku w pomiarach**
- *A: wynik zostaje przy danych — liczba wierszy (+ suma kontrolna w przebiegu walidacyjnym)* —
  **wybrane** jako główny: dokładny odpowiednik pomiaru polars-bio „stream”.
- *B: zapis do Parquetu przez executory* — później, jako drugi tryb.
- *C: cały wynik strumieniowo do klienta* — odłożone (koszt ograniczony przez sieć, wymaga
  obejścia mechanizmu pobierania wyniku w Balliście).

**Strona indeksu w overlap**
- *Zawsze mniejsze wejście, z przełącznikiem „zawsze df2”* — **wybrane**: zasada mniejszego
  wejścia + możliwość uczciwego porównania z polars-bio (który indeksuje zawsze df2), żeby zysk
  z wyboru strony mierzyć osobno od zysku z rozproszenia.

## 6. Projekt

### 6.1 Wspólny kształt planu

```
tryb shared (overlap, nearest, coverage, subtract):
  etap 0 (1 zadanie):  IndexBuild(wejście indeksowane)  ── zapis pliku indeksu ──► wspólny magazyn
                          └─► 1 wiersz: {ścieżka, wiersze, bajty, czas budowy}
  etap 1 (P zadań):    IndexedProbe(rekord z etapu 0, RowRangeScan(większe wejście, część i/P))
                          └─► ResultSink (tryb A)  ──►  P wierszy {rows[, checksum]}  ──► klient sumuje

tryb local:
  etap 1 (P zadań):    IndexedProbe(ścieżki wejścia indeksowanego, RowRangeScan(...)) → ResultSink
                       (pierwsze zadanie w procesie buduje indeks, pozostałe biorą go z pamięci procesu)

merge:
  etap 1 (P zadań):    RowRangeScan(część i/P) → PartialMerge (sortuje i skleja; wyjście posortowane)
  etap 2 (1 zadanie):  scalenie posortowanych strumieni (SortPreservingMergeExec) → FinalMerge → ResultSink
```

Scheduler w czasie planowania czyta wyłącznie metadane (stopki Parquetu: liczby wierszy, grupy
wierszy) — żadnych danych.

Pułapki znane z etapu 4, które ten kształt musi obejść:
- **Granica etapu musi być granicą etapu Ballisty.** Jeśli `IndexBuild` (1 partycja) będzie
  zwykłym dzieckiem węzła o P partycjach, każde z P zadań wykona go u siebie i indeks powstanie
  P razy. Granicę trzeba wymusić tak, jak dziś robi to `CoalescePartitionsExec` w overlap
  (Ballista tnie tam plan na etapy), i sprawdzić w EXPLAIN.
- **Rekord z etapu 0 nie może być zawężany do partycji zadania.** Ballista 55 przed wysłaniem
  zadania zawęża liście planu do partycji tego zadania (`restrict_plan_to_partitions`) —
  dokładnie to w etapie 4 psuło `Auto` w overlap. Każde zadanie etapu 1 musi widzieć cały
  (jednowierszowy) wynik etapu 0.
- **AQE jest włączone** (`ADAPTIVE_QUERY_PLANNER = true`): sprawdzić, że reguły adaptacyjne nie
  zmieniają kształtu planu (np. nie scalają ani nie dzielą partycji etapu sondującego).

Każde zapytanie niesie w ładunku (`DistPayload`) unikalny identyfikator nadany przez klienta;
służy do nazwania katalogu pliku indeksu i jako klucz w rejestrze indeksów procesu.

### 6.2 Równy podział większego wejścia (`RowRangeScan`)

- Liczba wierszy całego wejścia ze stopek Parquetu; podział na P ciągłych zakresów o równej
  liczbie wierszy (±1), każdy zakres rozpisany na odcinki (plik, grupa wierszy, przesunięcie,
  liczba wierszy).
- Odczyt odcinka przez `ParquetAccessPlan` + `RowSelection`; indeks stron w plikach pozwala
  pominąć strony spoza zakresu. Wejście czytane paczkami, bez sklejania.
- Uwaga: `PartitionedFile::extensions` (gdzie DataFusion trzyma plan dostępu) nie jest
  serializowane przez `datafusion-proto`, więc zakresy muszą jechać w parametrach naszego węzła
  (kodek) i być zamieniane na plan dostępu po stronie executora.
- Przy P ∈ {1, 2, 4, 8} i danych databio-8p zakresy pokrywają się z plikami; przy innym P podział
  wchodzi do środka grupy wierszy.

### 6.3 Indeks: tryby `shared` i `local`

**Plik indeksu (tryb `shared`).** Jeden nieskompresowany plik Arrow IPC w katalogu
`BIO_INDEX_DIR` (wspólny magazyn; na jednym hoście katalog lokalny), w podkatalogu
jednoznacznym dla zapytania. Zawartość:
- dane strony indeksowanej (tylko kolumny potrzebne w wyniku) — potrzebne w overlap i nearest,
  bo indeks wskazuje wiersze po pozycji; w coverage zbędne;
- struktury indeksu jako kolumny Arrow: węzły COITree per chromosom (overlap, coverage, subtract),
  `NearestIntervalIndex` (drzewo + `by_start` + `prefix_max_end`; `by_end` liczone leniwie jak
  dziś), `CountOverlapIndex` (`starts`, `ends`) dla count;
- nagłówek: magia, wersja formatu, wariant COITree (avx/neon/basic), rozmiar węzła, typ indeksu;
  niezgodność = błąd zapytania, nie ciche złe wyniki.

**Serializacja COITree.** Pola `COITree` w `coitrees` 0.4.0 są prywatne i bez serde → zvendorować
`coitrees` i dodać minimalne API „surowe części ↔ drzewo” (bez zmiany algorytmu). Konstruktory
i widoczność `NearestIntervalIndex`/`CountOverlapIndex` — łatki w zvendorowanym
`datafusion-bio-function-ranges`. Obie łatki opisane w `vendor/PATCH.md`.

**Ładowanie.** Plik mapowany do pamięci; dane Arrow bez kopiowania (`FileDecoder` z arrow-ipc).
Węzły drzewa: **preferowane bez kopiowania** (łatka pozwalająca drzewu działać na pożyczonym,
zmapowanym buforze) — wtedy na jednym hoście wszystkie executory współdzielą te same strony
pamięci. Wariant awaryjny: jedna kopia (`memcpy`) na proces, udokumentowana jako jedyna kopia
indeksu. Powód preferencji: przy P executorach po 1 slocie kopia na proces to P kopii indeksu
(nearest/coverage 7-8 indeksują ex-rna, 9,9 mln wierszy — kilkaset MB na kopię), co przy 5 GB
może nie zmieścić się w pamięci.

**Pamięć procesu executora.** Rejestr indeksów w procesie (`Arc`): pierwsze zadanie ładuje
(`shared`) albo buduje (`local`), pozostałe czekają i współdzielą. Wymóg: pamięć nie rośnie między
zapytaniami (wpis zwalniany po zapytaniu); pliki indeksu usuwane po zapytaniu.

**Tryb `local`.** Ten sam węzeł sondujący; zamiast rekordu z etapu 0 dostaje ścieżki wejścia
indeksowanego i parametry, czyta je wprost ze wspólnego magazynu (strumieniowo) i buduje indeks
tą samą funkcją co etap 0. Jeden etap. Przy P executorach po 1 slocie indeks powstaje P razy —
to właśnie mierzymy.

### 6.4 Operacje

**overlap.** Strona indeksowana: mniejsze wejście (suma wierszy ze stopek; remis → df2) albo
zawsze df2 (`BIO_OVERLAP_INDEX_SIDE=smaller|right`). Wynik zawsze w schemacie
`chrom_1, start_1, end_1, chrom_2, start_2, end_2` z `_1` = df1 niezależnie od strony indeksu.
Sondowanie: kernel strumieniowy z zvendorowanego crate'a (`interval_tree.rs`), paczka po paczce.
Zastępuje `collect_left_at_planning` i ścieżkę `CollectLeft`.

**nearest.** Indeksowane df2 (wymóg znaczenia operacji). `NearestIntervalIndex` + dane df2;
sondowanie df1 strumieniowo. Konwencja stron i `strict` jak dziś (`scenario.rs`). Usuwa
osadzanie df2 w planie.

**coverage.** Indeksowane df2; sam indeks (COITree albo `CountOverlapIndex`), bez danych.
Usuwa zbieranie df2 w schedulerze (`DistCoverageProvider::scan`) i `DistCoverageExec` w obecnej
postaci.

**subtract (wariant b).** Indeksowane df2 (COITree zbudowany tą samą funkcją co w polars-bio).
Dla każdej paczki df1: dla każdego przedziału zapytanie o nakładające się przedziały df2,
posortowanie trafień po początku, wypisanie niepokrytych fragmentów. Semantyka `strict`/`weak`,
współrzędne 0-based półotwarte i schemat wyniku — identyczne z polars-bio; df2 może zawierać
przedziały nakładające się nawzajem. Poprawność: testy wyroczni (`coverage_subtract_oracle.py`)
i suma kontrolna względem polars-bio.

**merge (dwie fazy).**
- Faza 1 (P zadań): `PartialMerge` na zakresie wierszy — logika kernela polars-bio (zebranie
  per chromosom, sortowanie, sweep), bez wymogu `KeyPartitioned`; wyjście posortowane po
  (chromosom, początek), deklarowane jako uporządkowanie wyjścia.
- Faza 2 (1 zadanie): `SortPreservingMergeExec` scala P posortowanych strumieni, `FinalMerge`
  przechodzi strumień raz i skleja przedziały na stykach faz. `n_intervals` sklejanych
  przedziałów **sumuje się**; `min_dist` i `strict` jak w fazie 1.
- Wyniki cząstkowe przechodzą przez wymianę Ballisty — to jest złożenie na końcu, dopuszczone
  wzorcem.

### 6.5 Tryb wyniku A

- Każdy silnik konsumuje **pełne paczki wyniku** (wszystkie kolumny kluczowe zmaterializowane —
  zakaz obcinania projekcji do zera kolumn) tam, gdzie powstają, i liczy wiersze.
- Przebiegi mierzone: tylko liczba wierszy. Przebieg walidacyjny (pierwszy, niemierzony): liczba
  wierszy + suma kontrolna (istniejąca definicja z `checksum.rs` / `bench/checksum.py`,
  niezależna od kolejności i addytywna: sumy częściowe sumują się modulo 2^64), porównana z
  odniesieniem.
- Ballista: węzeł `ResultSink` na końcu każdego zadania ostatniego etapu emituje jeden wiersz
  `{rows[, checksum]}`; klient (`bench_client`) sumuje. Tryb wybierany parametrem zapytania
  (pole w ładunku `DistPayload`, przenoszone przez kodek).
- polars-bio: runner iteruje `execute_stream()`, sumuje `num_rows`, paczkę od razu zwalnia
  (w przebiegu walidacyjnym liczy też sumę kontrolną).
- Czas: od wysłania zapytania do otrzymania końcowych liczb.
- Dotychczasowa ścieżka „pełny wynik do klienta” (`bench_client --output`, testy poprawności na
  małych danych porównujące wynik z wyroczniami) **zostaje** — tryb A jest dodatkowym trybem
  pomiarowym, nie zamiennikiem.

### 6.6 Kopie, IPC, LZ4

- Dane wejściowe i indeks nie przechodzą przez shuffle; jedyne wymiany Ballisty: rekord ścieżki
  (etap 0 → 1), wiersze `ResultSink`, wyniki cząstkowe merge.
- `ballista.shuffle.compression.codec=none` w konfiguracji klastra (pojedynczy host; na wielu
  maszynach do ponownej oceny).
- Usunięte: `broadcast.rs` (strażnik rozmiaru), ścieżka danych w `codec_io.rs`
  (`write_batch_ipc`/`read_batch_ipc`/`ipc_len`), zbieranie df2 w schedulerze.
- **Audyt kopii** (wynik etapu): tabela wszystkich przejść danych w nowych ścieżkach (gdzie, czy
  kopia, dlaczego) w `TECHNICAL.md` repozytorium `ballista-genomics`. Bez kopii muszą być:
  wejście sondujące → kernel, ładowanie danych indeksu, wynik → `ResultSink`. Kopie dopuszczalne
  i opisane: sama budowa indeksu, ewentualny `memcpy` węzłów drzewa raz na proces, sortowanie w
  fazie 1 merge, budowa kolumn wyniku (z natury nowe dane).

### 6.7 Konfiguracja

| Zmienna | Wartości | Domyślnie |
|---|---|---|
| `BIO_INDEX_MODE` | `shared`, `local` | `shared` |
| `BIO_OVERLAP_INDEX_SIDE` | `smaller`, `right` | `smaller` |
| `BIO_INDEX_DIR` | katalog wspólnego magazynu | podkatalog katalogu roboczego |
| `BIO_TARGET_PARTITIONS` | P | jak dziś |

Wszystkie procesy klastra i klient dostają te same wartości (jak `BIO_TARGET_PARTITIONS` dziś);
wartości trafiają do zapisu wyników serii. Ewentualne dopuszczenie P = 1 (dziś odrzucane, bo
DataFusion pomijał repartycję haszem) — do decyzji wykonawcy, skoro repartycji już nie ma.

### 6.8 Pomiary

- Scenariusze jak w `conf/blog/benchmark_single_thread-4tools-benchmark-2026.yaml`
  (polars-bio-bench): overlap, nearest, coverage na 1-2, 2-1, 3-7, 7-3, 7-8, 8-7; subtract na tych
  samych + 5-1; merge na 5, 1, 2, 3, 7, 8.
- Warianty: polars-bio (tryb A); Ballista `shared`+`smaller`; Ballista `local`+`smaller`;
  Ballista `shared`+`right` (tylko overlap). Sail nie bierze udziału do czasu własnej przebudowy.
- P jak w dotychczasowej serii scaling; topologia: P executorów po 1 slocie (executor = osobna
  maszyna).
- Raportowane: czas całkowity; dla Ballisty dodatkowo czas etapu 0 (budowa indeksu), jeśli
  dostępny z metryk.
- Duże scenariusze (7-8, 8-7, 5-1, merge 5) mogą nie zmieścić się w 5 GB — sprawdzić; niemieszczące
  się wykluczyć jawnie w konfiguracji serii, nie po cichu.
- Pomiary do pracy z pełną procedurą (wolna pamięć, przebieg ze swapem nieważny).
- Konfiguracja serii musi pozwalać na zmienne środowiskowe per wariant (`BIO_INDEX_MODE`,
  `BIO_OVERLAP_INDEX_SIDE`), przekazywane wszystkim procesom klastra i klientowi.
- Runner Saila i jego testy w `genomics-engines-bench` bez zmian (muszą dalej przechodzić).
  Po zmianach w `ballista-genomics` podbić submoduł `engines/ballista-genomics`.

### 6.9 Testy i dowody

- **Poprawność**: istniejące wyrocznie względem polars-bio dla 5 operacji × oba tryby indeksu ×
  (overlap) obie strony indeksu × P ∈ {2, 3, 4} (3 = podział w środku grupy wierszy).
- **Przypadki brzegowe**: merge — przedziały na styku zakresów, sumowanie `n_intervals`;
  subtract — przedziały stykające się (`strict`/`weak`), nakładające się przedziały df2, puste df2,
  chromosom tylko w df1; overlap — wybór strony przy równej liczbie wierszy.
- **Dowody rozproszenia** (asercje na EXPLAIN ANALYZE, następcy
  `test_ballista_distribution_evidence.py`): brak repartycji po chromosomie; w `shared` dokładnie
  jedna budowa indeksu z liczbą wierszy = |strona indeksowana|; w `local` liczba budów = liczba
  executorów; etap sondujący ma P zadań o liczbie wierszy wejścia równej ±1; brak danych w planie
  (plan zadania poniżej kilkudziesięciu KB dla każdej operacji).
- **Format pliku indeksu**: test w obie strony; odrzucenie niezgodnego nagłówka.
- **Pamięć**: RSS executorów nie rośnie między kolejnymi zapytaniami ponad ustalony margines.

## 7. Decyzje robocze (do potwierdzenia na dalszym etapie)

Realizowane tak jak opisano, ale traktowane jako robocze:
1. Tryb wyniku A jako główny tryb pomiarów.
2. Dwa tryby indeksu (`shared`, `local`), oba mierzone.
3. Strona indeksu w overlap: mniejsze wejście + przełącznik `right`.
4. Zasada mniejszego wejścia tylko w overlap; w nearest, coverage, subtract — df2 (zamiana stron
   wymagałaby kroku łączenia na końcu, a w coverage nie jest addytywna).

Zmiana którejkolwiek nie powinna wymagać przebudowy architektury — stąd przełączniki.

## 8. Pozostawione wykonawcy

Nazwy typów i modułów; dokładny układ pliku indeksu; mechanika rejestru indeksów (synchronizacja,
moment zwolnienia, usuwanie plików); sposób przekazania rekordu z etapu 0 do etapu 1; progi w
testach (rozmiar planu, margines RSS); zbieranie czasu etapu 0; czy `ResultSink` i tryb wyniku
idą przez SQL, czy przez ładunek; dopuszczenie P = 1.

## 9. Ryzyka

- Serializacja COITree wymaga zvendorowania `coitrees` — łatka musi pozostać minimalna (bez
  zmiany algorytmu), inaczej porównanie z polars-bio traci sens.
- Odczyt zakresów wierszy przez Ballistę (plan dostępu niesiony w naszym kodeku) — do sprawdzenia
  w pierwszej kolejności, bo od tego zależy równy podział.
- Wymuszenie granicy etapu dla `IndexBuild` i brak zawężania rekordu (sekcja 6.1) — drugie do
  sprawdzenia na samym początku; bez tego tryb `shared` po cichu buduje indeks P razy.
- Pamięć maszyny walidacyjnej przy dużych scenariuszach (polars-bio stream, overlap 7-8, P=8:
  ok. 5 GB szczytu w pomiarach diagnostycznych) i P kopii indeksu, jeśli węzły drzewa nie dadzą
  się współdzielić bez kopiowania (sekcja 6.3).
- Stały narzut Ballisty (rząd 0,1 s na zapytanie, teraz dwa etapy) dominuje przy małych parach —
  oczekiwane i do opisania, nie do „naprawienia”.

## 10. Kolejność prac

0. **Pomiar orientacyjny** (wyrzucany, nie do pracy): obecna Ballista z liczeniem wierszy na
   executorach dla overlap 8-7 przy P=8 — ile zostaje z ok. 30 s bez dostarczania wyniku.
1. Infrastruktura wspólna: `RowRangeScan`, `ResultSink` + tryb A w `bench_client` i runnerze
   polars-bio, `codec=none`.
2. Plik indeksu, łatki serializacji, rejestr w procesie, tryby `shared`/`local`.
3. overlap (+ wybór strony).
4. nearest, coverage (usunięcie danych z planu i strażnika).
5. subtract (wariant b).
6. merge (dwie fazy).
7. Audyt kopii, `TECHNICAL.md`, README obu repozytoriów.
8. Konfiguracja serii w `genomics-engines-bench` i seria pomiarowa.
