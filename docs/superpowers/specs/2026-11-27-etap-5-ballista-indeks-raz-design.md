# Etap 5 — Ballista: indeks budowany raz, równy podział, bez shuffle (projekt)

Data: 2026-11-27 · Status: zaakceptowany, zrewidowany po recenzji technicznej ·
Repozytoria: `ballista-genomics` (main 8be5473), `genomics-engines-bench` (main 9b92f7f),
dokumenty robocze w `distributed-polars-bio`. Sail jest poza zakresem tego etapu (osobny etap,
ten sam wzorzec).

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

Słownik: „kernel polars-bio” = kod biblioteki `datafusion-bio-function-ranges`
(biodatageeks/datafusion-bio-functions), z której zbudowany jest silnik polars-bio (polars-bio
0.37 z v0.24.0); Ballista używa jej zvendorowanej kopii v0.25.0 (port na DataFusion 55).

## 2. Stan obecny (diagnoza)

Potwierdzone w kodzie i w pomiarach diagnostycznych z 27.11.2026 (EXPLAIN ANALYZE; Apple M3 Max,
64 GB; P = liczba executorów po 1 slocie):

| Operacja | Obecnie | Problem |
|---|---|---|
| overlap | `IntervalJoinExec mode=CollectLeft` (`dist_provider.rs`, `collect_left_at_planning`); strona indeksowana idzie przez etap shuffle (IPC + LZ4 na dysk), każde zadanie pobiera ją całą i buduje własny COITree | indeks budowany P razy (3-7, P=4: `build_input_rows` 4,78 mln zamiast 1,19 mln); zbędny zapis na dysk i kompresja; indeksowane jest zawsze df2, także gdy większe (7-8: ex-rna, 9,9 mln) |
| nearest, coverage | scheduler wczytuje całe df2, skleja (`concat_batches`), wkleja do planu każdego zadania jako IPC (`codec_io.rs`, `bio_phys_codec.rs`, `coverage_node.rs`); strażnik rozmiaru robi wyrzucane kodowanie (`broadcast.rs`) | indeks budowany w każdym zadaniu; kopie: zbieranie, sklejanie, kodowanie ×(1 + zadania), `bytes.to_vec()` + dekodowanie; twardy limit gRPC; nearest buduje dodatkowo nieużywany indeks w schedulerze |
| merge, subtract | `KeyPartitioned(contig)` w zvendorowanych `MergeExec`/`SubtractExec` (`merge.rs:155`, `subtract.rs:208`) → shuffle po chromosomie | równoległość ≤ liczba chromosomów, nierówne obciążenie (chr19 = 36% zbioru 5); pełne zebranie partycji do `Vec<(i64,i64)>` per chromosom |
| wynik | zawsze zapisywany na dyski executorów (IPC + LZ4); klient pobiera części po zakończeniu zadania, po kolei; przy wysyłce executor dekoduje plik i ponownie kompresuje LZ4 (wpisane na sztywno w `flight_service.rs`) | overlap 7-8 (307 mln wierszy ≈ 15 GB Arrow), P=8: obliczenia 4,8 s, dostarczenie do 50 s |
| pomiar | `bench_client` (`bench_client.rs`) i runner polars-bio trzymają cały wynik w pamięci klienta, suma kontrolna po zatrzymaniu zegara | duże scenariusze nie mieszczą się w pamięci; polars-bio „stream” (liczenie wierszy) jest jedynym odniesieniem, które nie przenosi wyniku |

Dane wejściowe (databio-8p z polars-bio-bench): każdy zbiór to 8 plików Parquet o **prawie
równej** liczbie wierszy (różnice rzędu kilku wierszy, np. ex-anno 149 285–149 287),
**po jednej grupie wierszy (row group) na plik**, z indeksem stron (offset + column index,
zapis parquet-mr). Pliki **nie są posortowane** — każdy zawiera wszystkie chromosomy w losowej
kolejności.

## 3. Cele, nie-cele, anty-cele

**Cele**
- Wzorzec z sekcji 1 dla pięciu operacji: overlap, nearest, coverage, subtract, merge.
- Dwa tryby indeksu za przełącznikiem, oba mierzone: `shared` (raz i przekazany przez plik) i
  `local` (każdy executor buduje sam).
- Tryb wyniku A (liczba wierszy + suma kontrolna przy danych) w Balliście i polars-bio.
- Seria pomiarowa na scenariuszach z polars-bio-bench (sekcja 6.8).
- Audyt kopii Arrow dla nowego kodu, z tabelą przejść w dokumentacji technicznej.

**Nie-cele**
- Sail (osobny etap).
- Wiele maszyn (adresy 127.0.0.1/localhost w `ballista_node.rs` zostają; blokada pliku działa
  na jednym hoście — sekcja 6.3).
- Tryb wyniku B (zapis do Parquetu przez executory) i C (cały wynik strumieniowo do klienta) —
  później.
- Zmiany w samym polars-bio (paczka, build, upstream), fork Ballisty lub DataFusion.
- Wybór mniejszej strony indeksu w nearest, coverage, subtract.

**Anty-cele** (porażka, nawet jeśli wszystko działa)
- Podział danych po chromosomie albo po zakresach genomu wymagający shuffle.
- Dane wejściowe przechodzące przez shuffle; indeks budowany w każdym zadaniu (w trybie
  `shared`).
- Cały zbiór wejściowy zmaterializowany gdziekolwiek. Wyjątki z natury algorytmu: strona
  indeksowana (indeks i jej dane muszą być w pamięci, raz na proces) oraz 1/P zbioru w fazie 1
  merge (sortowanie tego wymaga). Większe wejście nigdy nie jest zbierane w całości.
- Dane w planie zadania.
- Benchmark, w którym silniki konsumują wynik w różny sposób albo liczą różnymi wariantami
  kompilacji tego samego kernela (sekcja 6.8).

## 4. Ograniczenia

- Ballista 55.0.0, DataFusion 55.2.0, zvendorowany `datafusion-bio-function-ranges` 0.25.0;
  integracja jako rozszerzenie (kodeki, własne węzły, własny binarny `ballista_node`), bez
  zmian w Balliście i DataFusion.
- **Łatki w kodzie zvendorowanym (tylko w naszym repo, nic upstream):**
  - Dotychczas wyłącznie widoczność (`pub`, reeksporty).
  - **Nowość tego etapu — łatki LOGIKI w `datafusion-bio-function-ranges`**, dozwolone wyłącznie
    tam, gdzie nie da się inaczej podać gotowego indeksu: (1) konstruktor `IntervalJoinExec`
    przyjmujący gotową stronę budującą (indeks + dane), (2) przechowywanie tablic
    `NearestIntervalIndex` i `CountOverlapIndex` w pożyczonej pamięci (plik zmapowany), zamiast
    własnych `Vec`. Algorytmy sondowania bez zmian.
  - Zvendorowanie `coitrees` 0.4.0 (biblioteka zewnętrzna, nie kod polars-bio) z łatką:
    `#[repr(C)]` węzłów, konstruktor z surowych części, wariant przechowywania pożyczonego.
    Algorytm drzewa bez zmian.
  - **Wymóg oznaczenia:** każda łatka logiki opisana w osobnej, wyróżnionej sekcji
    „LOGIC PATCHES (not visibility-only)” na początku `vendor/PATCH.md` (co, gdzie, dlaczego nie
    dało się inaczej, dowód braku zmiany algorytmu: testy wyroczni), z odwołaniem w
    `TECHNICAL.md` i README repozytorium `ballista-genomics`. Każde miejsce w kodzie oznaczone
    komentarzem `// LOGIC PATCH (ballista-genomics): …`.
- Trzy repozytoria w całości po angielsku (kod, komentarze, README, commity); komunikaty
  commitów bez stopek współautorstwa.
- Maszyna walidacyjna: 7,4 GB RAM, WSL z limitem 5 GB, 4 rdzenie fizyczne (8 wątków). Runner
  CI ma 2 vCPU (testy wymagające więcej executorów są pomijane, jak dziś).
- Kernele polars-bio używane wszędzie, gdzie wzorzec na to pozwala; świadomy wyjątek: subtract
  (sekcja 6.4).

## 5. Rozważane podejścia

**Skąd executory mają indeks**
- *Raz i przekazany* (`shared`) — wybrane, jako tryb domyślny.
- *Każdy executor buduje sam ze wspólnego magazynu* (`local`) — wybrane, jako drugi mierzony
  tryb. Gotowy indeks bywa większy od danych (węzły COITree ok. 1,5–2× danych; ex-anno: indeks
  65,7 MB w pamięci, Parquet ok. 10 MB, budowa 39 ms), więc opłacalność `shared` wymaga pomiaru.

**Jak w trybie `shared` indeks dociera do executorów**
- *W1: plik we wspólnym magazynie* — **wybrane**: nieskompresowany plik Arrow, mapowany do
  pamięci, raz na proces; bez Flight, LZ4, limitu gRPC; na jednym hoście jedna fizyczna kopia w
  pamięci podręcznej systemu.
- *W2: natywny broadcast Ballisty* — odrzucone: dysk + LZ4, ponowna kompresja przy pobraniu
  zdalnym, pobranie w każdym zadaniu.
- *Indeks w planie zadania* (jak dziś dane w nearest/coverage) — odrzucone: kopia na zadanie,
  limit gRPC, praca w schedulerze.

**Kto i kiedy buduje indeks w trybie `shared`**
- *Osobny etap Ballisty (etap 0 → etap 1)* — odrzucone po recenzji: nie da się go wymusić.
  `EnforceDistribution` (DataFusion 55.2, `enforce_distribution.rs:832-844, 786-810`) usuwa
  `CoalescePartitionsExec` nad dzieckiem o jednej partycji, więc „szew” znika i każde z P zadań
  buduje indeks u siebie; pod AQE prosty skan poniżej progu broadcastu jest dodatkowo wcielany
  do etapu (`distributed_exchange.rs:94-108`).
- *Dwa osobne zapytania Ballisty (budowa, potem sondowanie)* — odrzucone: dodatkowy narzut
  zapytania, koordynacja po stronie klienta.
- *Jeden etap + plik-blokada* — **wybrane**: pierwsze zadanie buduje i zapisuje plik, pozostałe
  czekają i mapują gotowy plik (sekcja 6.3). Plan jest jednoetapowy, więc odporny na AQE.

**subtract**
- *(a) kernel polars-bio*: każdy executor zbiera i sortuje swoje 1/P df1 — bez strumienia.
- *(b) własny subtract strumieniowy na COITree df2* — **wybrane**: ten sam wzorzec co overlap,
  poprawność sprawdzana względem polars-bio.

**merge** (jedno wejście, brak indeksu)
- *Dwie fazy: równoległe sortowanie i sklejanie równych części, scalenie posortowanych wyników
  na końcu* — **wybrane**: jedyny wariant bez wymiany danych przed końcem.
- *Po chromosomie* (dziś) — odrzucone (anty-cel). *Po zakresach genomu* — wymaga shuffle.

**Tryb wyniku w pomiarach**
- *A: wynik zostaje przy danych — liczba wierszy (+ suma kontrolna w przebiegu walidacyjnym)* —
  **wybrane** jako główny: odpowiednik pomiaru polars-bio „stream”.
- *B: zapis do Parquetu przez executory* — później. *C: cały wynik do klienta* — odłożone.

**Strona indeksu w overlap**
- *Zawsze mniejsze wejście, z przełącznikiem „zawsze df2”* — **wybrane**: zasada mniejszego
  wejścia + uczciwe porównanie z polars-bio (który indeksuje zawsze df2).

**Jak podać gotowy indeks kernelowi overlap**
- *Łatka logiki: konstruktor `IntervalJoinExec` z gotową stroną budującą* — **wybrane**:
  wykonuje się oryginalny kod sondujący (`IntervalJoinStream`), co zachowuje uczciwość porównania.
- *Własna pętla sondująca w naszym crate* — odrzucone: inny kod niż polars-bio, różnice
  wydajności nie do odróżnienia od różnic architektury.

## 6. Projekt

### 6.1 Kształt planu

```
overlap, nearest, coverage, subtract — JEDEN etap, P zadań (oba tryby indeksu):
  IndexedProbe( źródło indeksu,  DataSourceExec[RowRangeParquetSource, P grup plików] )
      └─► ResultSink (tryb A)  ──►  P wierszy {rows, checksum}  ──►  klient sumuje
  źródło indeksu:
    shared: plik w BIO_INDEX_DIR/<query_id>/ — pierwsze zadanie buduje pod blokadą, reszta mapuje
    local:  pierwsze zadanie w procesie buduje w pamięci, reszta zadań procesu współdzieli

merge — dwa etapy:
  etap 1 (P zadań): PartialMerge( DataSourceExec[RowRangeParquetSource, P grup] )  → wyjście posortowane
  etap 2 (1 zadanie): SortPreservingMergeExec → FinalMerge → ResultSink
```

Scheduler w czasie planowania czyta wyłącznie metadane (stopki Parquetu) — żadnych danych.

Zasady wynikające z mechaniki Ballisty 55 (sprawdzone w źródłach):
- **Wejście sondujące musi być `DataSourceExec` z `FileScanConfig`.** Ballista zawęża zadanie do
  jego partycji tylko dla swoich typów liści (`ShuffleReaderExec`, `DataSourceExec` z plikami
  lub pamięcią, `PlaceholderRow`, `Empty`; `task_builder.rs:236-262`). Własny liść „po cichu”
  zostaje z pełną liczbą partycji i każde zadanie przeczytałoby wszystkie P części.
- **Wejście indeksowane czytane wewnątrz węzła `IndexedProbe`** (ścieżki w parametrach węzła),
  nigdy jako wielopartycyjne dziecko w planie.
- **Rekord/dziecko wymagające `SinglePartition` nie jest zawężane** (`task_builder.rs:191-212`) —
  dotyczy fazy 2 merge.
- **AQE zostaje włączone** (domyślne w Ballista 55); kształt planu sprawdzany testami EXPLAIN na
  ścieżce AQE. Scalanie partycji przez AQE (`coalesce_partitions.rs`, domyślnie wyłączone)
  przypięte jawnie jako wyłączone. Wyłączenie AQE tylko, jeśli udowodnimy, że psuje plan —
  wtedy z opisem w `TECHNICAL.md`.

Każde zapytanie niesie w ładunku (`DistPayload`) unikalny identyfikator nadany przez klienta
(`query_id`): nazwa katalogu pliku indeksu i klucz w rejestrze indeksów procesu.

### 6.2 Równy podział większego wejścia

- Węzeł odczytu: standardowy `DataSourceExec` + `FileScanConfig` z P grupami plików, z własnym
  `FileSource` opakowującym `ParquetSource` (`RowRangeParquetSource`), który niesie zakresy
  wierszy.
- Serializacja: `RowRangeParquetSource::try_to_proto` zostaje domyślne (`Ok(None)`), więc
  `datafusion-proto` przekazuje go naszemu kodekowi (`physical_plan/mod.rs:1239-1251`); kodek
  niesie zakresy, a po stronie executora odtwarza je jako rozszerzenie `ParquetAccessPlan`
  (`RowSelection`) dla każdego pliku. (`PartitionedFile::extensions` nie jest serializowane —
  `proto.rs:66-91` — dlatego zakresy jadą w kodeku.)
- `repartitioned()` zwraca `None`: `EnforceDistribution` (uruchamiany ponownie przez AQE) nie
  może przeciąć grup po bajtach.
- Reguła podziału: jeśli podział po całych plikach daje nierównowagę ≤ 0,1% (np. P ∈ {1, 2, 4, 8}
  na databio-8p), grupy = całe pliki bez wyboru wierszy; w przeciwnym razie ciągłe zakresy
  wierszy o równej liczbie (±1), rozpisane na (plik, grupa wierszy, przesunięcie, liczba), z
  pomijaniem stron dzięki indeksowi stron.

### 6.3 Indeks

**Plik indeksu (tryb `shared`).** Nieskompresowany plik Arrow IPC w `BIO_INDEX_DIR/<query_id>/`.
Zawartość:
- dane strony indeksowanej (tylko kolumny potrzebne w wyniku) — overlap i nearest (indeks wskazuje
  wiersze po pozycji); w coverage zbędne;
- struktury indeksu jako kolumny Arrow: węzły COITree per chromosom; w overlap klucze to haszy
  `u64` chromosomu z `create_hashes` o stałych ziarnach (`interval_join.rs:134-138`), zapisywane
  wprost; `NearestIntervalIndex` (drzewo, `by_start`, `prefix_max_end`, `by_end` — wszystko
  liczone raz i zapisane w pliku, żeby `by_end` nie powstawał w każdym procesie);
  `CountOverlapIndex` (`starts`, `ends`);
- nagłówek: magia, wersja formatu, wariant COITree (avx/neon/basic), rozmiar węzła, typ indeksu;
  niezgodność = błąd zapytania.

**Protokół pliku-blokady (jeden host).**
1. Każde zadanie wylicza ścieżkę z `query_id` i parametrów indeksu.
2. Pierwsze próbuje atomowo utworzyć plik blokady (`create_new`); kto wygra — buduje indeks
   (czytając stronę indeksowaną strumieniowo), zapisuje do pliku tymczasowego i atomowo zmienia
   nazwę na docelową; na błąd zapisuje znacznik błędu.
3. Pozostałe czekają na plik docelowy albo znacznik błędu (z limitem czasu), potem mapują plik.
4. Wiele maszyn wymagałoby atomowego tworzenia na wspólnym magazynie (np. warunkowy zapis w
   object storage) — poza zakresem; ograniczenie opisane.

**Ładowanie.** `mmap` + `FileDecoder` z arrow-ipc z `require_alignment = true` (domyślne `false`
po cichu kopiuje źle wyrównane bufory — `reader.rs:1032-1063`); asercja wyrównania (węzły AVX:
32 B). Węzły drzewa i tablice nearest/count **bez kopiowania** (pożyczona pamięć — łatki z
sekcji 4), więc na jednym hoście wszystkie executory współdzielą te same strony. Rozmiar
orientacyjny: ex-rna jako strona indeksowana ≈ 300+ MB węzłów (Basic) + ok. 360 MB tablic nearest
— przy P kopiach nie zmieściłoby się w 5 GB, stąd wymóg braku kopii.

**Rejestr indeksów w procesie executora.** Klucz `query_id` (+ parametry); pierwsze zadanie
ładuje (`shared`) albo buduje (`local`), pozostałe czekają i współdzielą przez `Arc`. Pamięć nie
rośnie między zapytaniami (wpis zwalniany, gdy przychodzi nowy `query_id` albo po zapytaniu);
pliki indeksu usuwane po zapytaniu.

**Tryb `local`.** Ten sam węzeł `IndexedProbe`, bez pliku i blokady: pierwsze zadanie w procesie
czyta stronę indeksowaną ze wspólnego magazynu i buduje indeks tą samą funkcją co w `shared`.
Przy P executorach po 1 slocie indeks powstaje P razy — to właśnie mierzymy.

### 6.4 Operacje

**overlap.** Strona indeksowana: mniejsze wejście (suma wierszy ze stopek; remis → df2) albo
zawsze df2 (`BIO_OVERLAP_INDEX_SIDE=smaller|right`). Wynik zawsze w schemacie
`chrom_1, start_1, end_1, chrom_2, start_2, end_2` z `_1` = df1 niezależnie od strony indeksu.
Kernel: `IntervalJoinExec`/`IntervalJoinStream` (`interval_join.rs`; dziś budują indeks sami w
`collect_left_input`, `:605-688`, do prywatnego `JoinLeftData`) — **łatka logiki**: konstruktor
przyjmujący gotowy `JoinLeftData` (indeks + dane strony budującej). Sondowanie paczka po paczce,
bez zmian. Zastępuje `collect_left_at_planning` i ścieżkę `CollectLeft`.

**nearest.** Indeksowane df2. `NearestIntervalIndex` + dane df2 z pliku (łatka: pożyczona
pamięć); sondowanie df1 strumieniowo. Konwencja stron i `strict` jak dziś (`scenario.rs`).
Kopia start/end strony indeksowanej w `get_nearest_stream` (`nearest.rs` ok. 283-291) — usunąć,
jeśli łatka pozwoli, inaczej opisać w audycie.

**coverage.** Indeksowane df2; sam indeks (COITree albo `CountOverlapIndex`), bez danych.
Kernel: `get_stream`/`get_count_stream` (`interval_tree.rs:197-318`). Usuwa zbieranie df2 w
schedulerze (`DistCoverageProvider::scan`) i obecną postać `DistCoverageExec`.

**subtract (wariant b).** Indeksowane df2 (COITree tą samą funkcją co w polars-bio). Dla każdej
paczki df1: dla każdego przedziału zapytanie o nakładające się przedziały df2 (zawężenie
zapytania jak w `interval_tree.rs:227-230`, warunek `strict`: `rs < le && re > ls`),
posortowanie trafień, wypisanie niepokrytych fragmentów. Zgodność z polars-bio (`subtract.rs`):
- puste przedziały df2 dzielą przedziały df1 (`subtract.rs:420-428`);
- COITree jest na `i32`, polars-bio subtract na `i64` (ze specjalnym `i64::MAX`): współrzędne
  spoza zakresu `i32` → jawny błąd zapytania;
- dodatkowe kolumny df1 (`has_extra_cols`) przechodzą do wyniku (`take` po wierszu df1);
- df2 może zawierać przedziały nakładające się nawzajem.
Poprawność: wyrocznie (`coverage_subtract_oracle.py`) i suma kontrolna względem polars-bio.

**merge (dwie fazy).**
- `MergeExec`/`SubtractExec` nigdy nie wiszą w drzewie planu (ich `KeyPartitioned` wymusiłoby
  shuffle). `PartialMerge` tworzy `MergeExec { input: … }` (pola publiczne, `merge.rs:119-127`)
  wewnątrz `execute()` — bez łatki.
- Faza 1 (P zadań): wyjście posortowane po (nazwa chromosomu, początek)
  (`grouped_stream.rs:105-111`), deklarowane jako uporządkowanie wyjścia.
- Faza 2 (1 zadanie): Ballista tnie etap na `SortPreservingMergeExec` (`planner.rs:263`; pod AQE
  `ExchangeExec` zachowuje porządek), `FinalMerge` przechodzi strumień raz i skleja przedziały na
  stykach; `n_intervals` sklejanych przedziałów **sumuje się**.
- `min_dist ≥ 0` wymagane (dla ujemnych sklejanie dwufazowe nie jest równoważne jednemu
  przebiegowi; SQL dziś przyjmuje dowolne `i64` — `dist_udtf.rs:89`).
- Wyniki cząstkowe przechodzą przez wymianę Ballisty — złożenie na końcu, dopuszczone wzorcem.
  Uwaga: między executorami jadą przez Flight z LZ4 wpisanym na sztywno, niezależnie od
  ustawienia kodeka.

### 6.5 Tryb wyniku A

- Wybierany flagą w ładunku (`DistPayload`), nie przez SQL: przy trybie A schemat dostawcy to
  `{rows, checksum}`, więc obcinanie projekcji nie może wyzerować kolumn wyniku.
- `ResultSink` na końcu każdego zadania ostatniego etapu konsumuje **pełne paczki wyniku**,
  mapuje kolumny na schemat znormalizowany per operacja (w Ruście, jak dziś aliasy SQL w
  `scenario.rs`, łącznie z zamianą stron w nearest) i emituje jeden wiersz `{rows, checksum}`.
  Suma kontrolna addytywna (`checksum.rs:79-86`); klient sumuje.
- Przebiegi mierzone: tylko liczba wierszy; przebieg walidacyjny (pierwszy, niemierzony): liczba
  wierszy + suma kontrolna porównana z odniesieniem. Harness: `validity.py` (dziś odrzuca raport
  bez sumy kontrolnej, `:43-44`, i porównuje ją w każdym przebiegu, `:83`) ma akceptować
  przebiegi mierzone bez sumy; odniesienie bez zmian (`orchestrator.py:432`).
- `bench_client` w trybie A nie trzyma paczek; runner polars-bio iteruje `execute_stream()`,
  sumuje `num_rows`, paczkę od razu zwalnia (w walidacji liczy też sumę kontrolną).
- Czas: od wysłania zapytania do otrzymania końcowych liczb.
- Dotychczasowa ścieżka „pełny wynik do klienta” (`--output`, testy poprawności na małych
  danych) **zostaje**.

### 6.6 Kopie, IPC, LZ4

- Dane wejściowe i indeks nie przechodzą przez shuffle; jedyne wymiany Ballisty: wiersze
  `ResultSink` i wyniki cząstkowe merge.
- `ballista.shuffle.compression.codec=none` w konfiguracji klastra (dotyczy zapisu shuffle;
  pobranie przez Flight i tak kompresuje — nie do zmiany bez forka, istotne tylko dla merge).
- Usunięte: `broadcast.rs`, ścieżka danych w `codec_io.rs`, zbieranie df2 w schedulerze.
- **Audyt kopii** (wynik etapu): tabela wszystkich przejść w nowych ścieżkach (gdzie, czy kopia,
  dlaczego) w `TECHNICAL.md`. Bez kopii muszą być: wejście sondujące → kernel, ładowanie pliku
  indeksu, wynik → `ResultSink`. Dopuszczalne i opisane: budowa indeksu, sortowanie w fazie 1
  merge, budowa kolumn wyniku (z natury nowe dane), kopie wewnątrz kerneli, których nie da się
  usunąć łatką (np. `nearest.rs`), z uzasadnieniem.

### 6.7 Konfiguracja

| Zmienna | Wartości | Domyślnie |
|---|---|---|
| `BIO_INDEX_MODE` | `shared`, `local` | `shared` |
| `BIO_OVERLAP_INDEX_SIDE` | `smaller`, `right` | `smaller` |
| `BIO_INDEX_DIR` | katalog wspólny dla wszystkich procesów klastra | wspólny katalog roboczy klastra (dziś cwd procesów, `engines.py:321`), **nie** `--work-dir` executora (osobny dla każdego, `engines.py:300-306`) |
| `BIO_TARGET_PARTITIONS` | P | jak dziś |

Wszystkie procesy klastra i klient dostają te same wartości; trafiają do zapisu wyników serii.
Ewentualne dopuszczenie P = 1 — do decyzji wykonawcy.

### 6.8 Pomiary

- **Uczciwość kompilacji (zadanie wstępne):** wariant COITree (avx/neon/basic) wybierany jest w
  czasie kompilacji (`coitrees/src/lib.rs:21-44`); nasz build na WSL x86_64 bez `RUSTFLAGS` daje
  prawdopodobnie `basic`. Ustalić, jakim wariantem (i z jakimi `target-feature`) zbudowane jest
  polars-bio z paczki, i zbudować `ballista-genomics` tak samo; zapisać w wynikach serii.
  Sprawdzić, czy dotyczy to wcześniejszych wyników, i odnotować.
- Scenariusze jak w `conf/blog/benchmark_single_thread-4tools-benchmark-2026.yaml`
  (polars-bio-bench): overlap, nearest, coverage na 1-2, 2-1, 3-7, 7-3, 7-8, 8-7; subtract na tych
  samych + 5-1; merge na 5, 1, 2, 3, 7, 8.
- Warianty: polars-bio (tryb A); Ballista `shared`+`smaller`; Ballista `local`+`smaller`;
  Ballista `shared`+`right` (tylko overlap). Sail nie bierze udziału do czasu własnej przebudowy.
- P jak w dotychczasowej serii scaling; topologia: P executorów po 1 slocie (executor = osobna
  maszyna).
- Raportowane: czas całkowity; dla Ballisty dodatkowo czas budowy indeksu (z metryk/logu węzła).
- Duże scenariusze (7-8, 8-7, 5-1, merge 5) mogą nie zmieścić się w 5 GB — sprawdzić; niemieszczące
  się wykluczyć jawnie w konfiguracji serii.
- Pomiary do pracy z pełną procedurą (wolna pamięć, przebieg ze swapem nieważny).
- Konfiguracja serii obsługuje zmienne środowiskowe per wariant, przekazywane wszystkim procesom.
- Runner Saila i jego testy w `genomics-engines-bench` bez zmian (muszą przechodzić). Po zmianach
  w `ballista-genomics` podbić submoduł `engines/ballista-genomics`.

### 6.9 Testy i dowody

- **Poprawność**: istniejące wyrocznie względem polars-bio dla 5 operacji × oba tryby indeksu ×
  (overlap) obie strony indeksu × P ∈ {2, 3, 4} (3 = podział w środku grupy wierszy).
- **Przypadki brzegowe**: merge — przedziały na styku zakresów, sumowanie `n_intervals`,
  odrzucenie `min_dist < 0`; subtract — przedziały stykające się (`strict`/`weak`), puste
  przedziały df2, nakładające się przedziały df2, puste df2, chromosom tylko w df1, dodatkowe
  kolumny df1, współrzędne poza `i32`; overlap — wybór strony przy równej liczbie wierszy.
- **Dowody rozproszenia** (EXPLAIN ANALYZE i liczniki węzłów, następcy
  `test_ballista_distribution_evidence.py`): brak repartycji po chromosomie; plan jednoetapowy
  (poza merge); w `shared` dokładnie jedna budowa indeksu na zapytanie; w `local` liczba budów =
  liczba executorów; P zadań z wejściem zgodnym z regułą podziału; brak danych w planie (plan
  zadania poniżej kilkudziesięciu KB).
- **Plik-blokada**: współbieżne zadania (jedna budowa), błąd budującego (pozostałe kończą się
  błędem, nie wiszą), limit czasu.
- **Format pliku indeksu**: test w obie strony; odrzucenie niezgodnego nagłówka i złego
  wyrównania; brak kopii przy ładowaniu (`require_alignment = true`).
- **Łatki logiki**: każda pokryta testem wyroczni pokazującym identyczny wynik z indeksem
  zbudowanym na miejscu i podanym z zewnątrz.
- **Pamięć**: RSS executorów nie rośnie między kolejnymi zapytaniami ponad ustalony margines.

## 7. Decyzje robocze (do potwierdzenia na dalszym etapie)

1. Tryb wyniku A jako główny tryb pomiarów.
2. Dwa tryby indeksu (`shared`, `local`), oba mierzone.
3. Strona indeksu w overlap: mniejsze wejście + przełącznik `right`.
4. Zasada mniejszego wejścia tylko w overlap; w nearest, coverage, subtract — df2.

Zmiana którejkolwiek nie powinna wymagać przebudowy architektury — stąd przełączniki.

## 8. Pozostawione wykonawcy

Nazwy typów i modułów; dokładny układ pliku indeksu; szczegóły rejestru indeksów
(synchronizacja, moment zwolnienia); mechanika oczekiwania na plik (sondowanie/powiadomienie,
limit czasu); progi w testach (rozmiar planu, margines RSS); zbieranie czasu budowy indeksu;
dopuszczenie P = 1; dokładny kształt łatek logiki, o ile spełniają wymogi z sekcji 4.

## 9. Ryzyka

- **Łatki logiki** muszą pozostać minimalne i nie zmieniać algorytmów — inaczej porównanie z
  polars-bio traci sens; pilnują tego testy wyroczni i opis w `PATCH.md`.
- **Odczyt zakresów wierszy** przez własny `FileSource` niesiony w kodeku — do sprawdzenia w
  pierwszej kolejności (prototyp + EXPLAIN na ścieżce AQE).
- **AQE** może zmieniać kształt planu przy ponownej optymalizacji — testy EXPLAIN na ścieżce AQE.
- **Pamięć** maszyny walidacyjnej przy dużych scenariuszach (polars-bio stream, overlap 7-8, P=8:
  ok. 5 GB szczytu w pomiarach diagnostycznych), zwłaszcza gdyby pożyczona pamięć dla indeksu
  nearest się nie udała.
- **Blokada pliku** działa na jednym hoście; na wielu maszynach potrzebny inny mechanizm.
- **Stały narzut** Ballisty (rząd 0,1 s na zapytanie) dominuje przy małych parach — oczekiwane i
  do opisania.

## 10. Kolejność prac

0. **Pomiar orientacyjny** (wyrzucany, nie do pracy): obecna Ballista z liczeniem wierszy na
   executorach dla overlap 8-7 przy P=8 — ile zostaje z ok. 30 s bez dostarczania wyniku.
   **Ustalenie wariantu COITree** w polars-bio i w naszym buildzie (sekcja 6.8).
1. Prototyp ryzyk: `RowRangeParquetSource` przez kodek + EXPLAIN na ścieżce AQE (P zadań,
   każde ze swoją częścią).
2. Infrastruktura wspólna: `ResultSink` + tryb A w `bench_client`, runnerze polars-bio i
   `validity.py`; `codec=none`.
3. Łatki: `coitrees` (repr, surowe części, pamięć pożyczona), łatki logiki w
   `datafusion-bio-function-ranges`; sekcja „LOGIC PATCHES” w `PATCH.md`.
4. Plik indeksu, protokół blokady, rejestr w procesie, tryby `shared`/`local`.
5. overlap (+ wybór strony).
6. nearest, coverage (usunięcie danych z planu i strażnika).
7. subtract (wariant b).
8. merge (dwie fazy).
9. Audyt kopii, `TECHNICAL.md`, README obu repozytoriów.
10. Konfiguracja serii w `genomics-engines-bench` i seria pomiarowa.
