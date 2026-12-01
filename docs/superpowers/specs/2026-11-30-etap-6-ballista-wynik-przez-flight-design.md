# Etap 6 — Ballista: dostarczenie wyniku do klienta przez Arrow Flight (projekt)

Data: 2026-11-30 · Status: do akceptacji ·
Repozytoria: `ballista-genomics` (main 227d0d7), `genomics-engines-bench` (main 71596b0),
dokumenty robocze w `distributed-polars-bio`. Sail jest poza zakresem.

## 1. Cel i uzasadnienie

W serii `index_once` (29.11.2026) Ballista była mierzona w trybie wyniku A. Wiersze wyniku
powstają na executorach, są tam zliczane i porzucane, a klient dostaje tylko P wierszy
`{rows, checksum}`. Polars-bio w tym samym trybie oddaje każdą paczkę wyniku do Pythona
(`execute_stream()` → `to_pyarrow()` → liczenie). Czasy obu silników mierzą więc co innego:
- Ballista: „policzyć”;
- polars-bio: „policzyć i dostarczyć wiersze do programu użytkownika”.

Przy dużych wynikach różnica jest istotna: overlap 7-8 i 8-7 mają 307 mln wierszy (ok. 15 GB
Arrow), subtract 5-1 50 mln, subtract 8-7 38 mln.

Cel etapu: nowy tryb wyniku **stream**. Każde zadanie ostatniego etapu Ballisty przesyła
swoje paczki wyniku przez Arrow Flight do klienta, **w trakcie liczenia**. Mierzony czas
obejmuje odcinek od wysłania zapytania do chwili, gdy klient ma ostatni wiersz, tak jak
w polars-bio.

Są dwa odbiorcy, mierzeni osobno:
- **Python** (`pyarrow.flight`): wiersze kończą w procesie Pythona i są liczone pętlą jak
  w runnerze polars-bio; porównanie symetryczne z polars-bio;
- **Rust** (`bench_client`): koszt samego silnika i transportu, bez narzutu Pythona.

Wstępny pomiar poza repozytorium (30.11.2026, przy otwartym VS Code):
- dane: 15,1 GB (307 mln wierszy po 49 B, paczki po 8192 wiersze) przesłane przez Flight na
  localhoście z P procesów do jednego odbiorcy w Pythonie (CPU 0,1);
- mediany: P = 1 13,2 s, P = 4 9,8 s, P = 8 9,7 s (ok. 1,5 GB/s);
- od P = 4 wąskim gardłem jest odbiorca.

## 2. Stan obecny

- **Tryb `full`.** Ostatni etap kończy się `ShuffleWriterExec`, czyli plikami Arrow IPC na
  dysku executora. Klient czeka na stan `Successful` zadania, potem pobiera partycje po kolei
  przez Flight `do_get`. LZ4 jest wpisane na sztywno w `flight_service.rs` Ballisty.
  `bench_client` trzyma cały wynik w pamięci i nie mieści 307 mln wierszy w 5 GB. Tej ścieżki
  nie da się poprawić bez zmian w kodzie Ballisty.
- **Tryb A** (`count`, `checksum`). `ResultSinkExec` na szczycie ostatniego etapu
  (`dist_provider.rs`) przemianowuje kolumny na schemat znormalizowany, bez kopii danych.
  Emituje jeden wiersz na partycję.
- **Rozmieszczenie na CPU.** `bench_client` i scheduler działają na rdzeniu systemowym
  (CPU 0, 1). Polars-bio liczy i konsumuje wynik na P CPU bloku.
- **Zależności.** `arrow-flight` 59.3.2 i `tonic` 0.14.6 są już w `Cargo.lock` jako zależności
  Ballisty.

## 3. Cele, nie-cele, anty-cele

**Cele.**
- G1: tryb wyniku `stream` w ballista-genomics, czyli węzeł `ResultStreamExec`.
- G2: odbiorca w Rust w `bench_client`.
- G3: odbiorca w Pythonie w genomics-engines-bench (nowy runner).
- G4: walidacja.
  - Rozgrzewka liczy sumę kontrolną *odebranych* wierszy po stronie odbiorcy i porównuje ją
    z referencją polars-bio.
  - Każdy przebieg sprawdza, że liczba odebranych wierszy równa się sumie `rows` zgłoszonej
    przez zadania.
- G5: seria pomiarowa `result_delivery`.

**Nie-cele.**
- Tryb B (zapis do Parquetu).
- Sail.
- Wiele maszyn. Projekt jej nie blokuje: adres odbiorcy jest konfigurowalny.
- Kompresja w przesyle.
- Zmiana sposobu pomiaru polars-bio.
- Poprawki nearest 7-8 i kernela subtract.

**Anty-cele**, czyli rzeczy, przy których rozwiązanie jest nieudane, nawet jeśli działa:
- buforowanie całego wyniku gdziekolwiek, na executorze albo u klienta; pamięć ma być
  ograniczona;
- ciche gubienie albo dublowanie paczek;
- dostarczanie przez pliki lub dysk.

## 4. Ograniczenia

- Zero zmian w Ballista 55.0.0, DataFusion 55.2.0 i polars-bio 0.37.0.
- Łatki logiki tylko w `vendor/`, oznaczone; ten etap ich nie przewiduje.
- `arrow-flight` w wersji, której używa Ballista (59.3.2), dodany jako bezpośrednia zależność;
  bez nowych wersji `arrow` i `tonic`.
- ballista-genomics i genomics-engines-bench w całości po angielsku: kod, komentarze,
  dokumentacja i commity.
- `CARGO_BUILD_JOBS=1`; testy zielone przed każdym commitem; commity bez stopki atrybucji.
- Seria na jednym hoście; uruchamia ją użytkownik z Windows Terminal po checkliście RAM.

## 5. Podejścia

1. **Poprawić wbudowaną ścieżkę wyniku Ballisty** (bez dysku, bez LZ4, pobieranie w trakcie).
   Odrzucone: wymaga zmian w Balliście (`ShuffleWriterExec`, `flight_service.rs`, klient
   czekający na `Successful`).
2. **Własny węzeł, który wypycha paczki do klienta** (`do_put`; klient stawia serwer Flight).
   **Wybrane.** Działa w zadaniach Ballisty przez publiczne API rozszerzeń, tak jak
   `ResultSinkExec`. Strumień jest prosty: jeden kierunek i naturalne hamowanie przez kontrolę
   przepływu HTTP/2.
3. **Klient ciągnie paczki z executorów** (każde zadanie wystawia serwer Flight, klient robi
   `do_get`). Odrzucone: każde zadanie potrzebowałoby własnego portu, a klient musiałby znać
   adresy zadań, zanim one wystartują. Więcej ruchomych części bez zysku.

Odbiorca: Python i Rust, oba (decyzja użytkownika), mierzone jako osobne warianty.

## 6. Projekt

### 6.1 Tryb `stream` w opcjach zapytania

- `ResultMode::Stream`, w CLI `--result-mode stream`.
- `DistOptions` dostaje `stream_endpoint: Option<String>` (np. `grpc://127.0.0.1:PORT`),
  kodowany w payloadzie zapytania. Dzięki temu scheduler i każdy executor widzą adres klienta.
- Tryb `stream` bez adresu to błąd planowania.
- Tryb `stream` dotyczy zapytań `bench_client`. Zapytania `dist_ops` z `ORDER BY` zostają przy
  `full`.

### 6.2 `ResultStreamExec` (`src/result_stream.rs`)

- **Miejsce w planie.** Ten sam punkt wstawienia co `ResultSinkExec`, z tą samą normalizacją
  schematu (przemianowanie kolumn bez kopii; dla nearest zamiana stron jak w `scenario.rs`).
- **`execute(p)`:**
  1. łączy się z `stream_endpoint` (`FlightServiceClient`);
  2. otwiera `do_put` z deskryptorem identyfikującym zapytanie, partycję p i liczbę partycji P;
  3. koduje paczki wejścia w miarę ich powstawania (`FlightDataEncoderBuilder`, Arrow IPC bez
     kompresji) i wysyła je;
  4. kontrola przepływu HTTP/2 hamuje zadanie, gdy odbiorca nie nadąża, więc pamięć jest
     ograniczona do okien przesyłu;
  5. po końcu wejścia zamyka strumień, czeka na potwierdzenie serwera i emituje jeden wiersz
     `{rows, checksum = null}` (schemat jak w trybie A).
- **Błędy.**
  - Błąd połączenia lub wysyłki to błąd zadania, a więc całego zapytania, bez zawieszenia.
  - Ponowienie zadania przez Ballistę po częściowym wysłaniu dublowałoby wiersze u odbiorcy.
    Odbiorca odrzuca więc drugi strumień dla tej samej (zapytanie, partycja) i przebieg kończy
    się błędem.
- **Paczki** w rozmiarze wyjścia kernela, bez łączenia.
- **Koder.** Węzeł jest w `bio_phys_codec.rs`: operacja, kolumny, adres, id zapytania.
- **Metryki:** `output_rows`, `bytes_sent`, `send_time`.

### 6.3 Odbiorca w Rust (`bench_client --result-mode stream`)

- `bench_client` stawia serwer Flight (`tonic`) na `127.0.0.1:0`, wpisuje jego adres do
  `DistOptions` i wysyła zapytanie.
- Równolegle przyjmuje P strumieni `do_put`. W merge strumień jest jeden, bo ostatni etap
  (`FinalMergeExec`) ma jedną partycję. Każdą paczkę liczy albo w przebiegach
  walidujących przekazuje do `Checksum` (`checksum.rs`), potem ją porzuca.
- **Koniec:** zapytanie Ballisty zwróciło P wierszy podsumowania i wszystkie strumienie są
  zamknięte. Klient sprawdza wtedy, że suma `rows` równa się liczbie odebranych wierszy.
- **Czas:**
  - `t_total_s` mierzy od wysłania zapytania do ostatniego z tych zdarzeń;
  - `phases.first_batch_s` to chwila pierwszej odebranej paczki.
- **Opcja `--stream-to ADDR`** (odbiorca zewnętrzny): `bench_client` nie stawia serwera, tylko
  wysyła zapytanie z tym adresem. Wypisuje JSON z sumą `rows` zadań i znacznikiem czasu
  wysłania zapytania (`t_submit_unix`), który służy runnerowi w Pythonie.

### 6.4 Odbiorca w Pythonie (genomics-engines-bench, nowy runner)

- Runner stawia w swoim procesie serwer `pyarrow.flight` na `127.0.0.1:0`.
- Uruchamia `bench_client --result-mode stream --stream-to …`.
- W `do_put` odbiera paczki tą samą pętlą co runner polars-bio: liczenie wierszy albo
  `Checksum.update` w rozgrzewce.
- Kończy, gdy `bench_client` zakończył pracę i wszystkie strumienie są zamknięte. Porównuje
  liczby.
- Wypisuje linię JSON w formacie runnerów, z `extra.result_mode = "stream"` i
  `extra.receiver = "python"`.
- **Zegar:** od `t_submit_unix` do ostatniej odebranej paczki. Start procesu `bench_client` jest
  wyłączony z pomiaru, tak jak w polars-bio start procesu i importy.
- **CPU:** odbiorca działa na rdzeniu systemowym, jak dziś `bench_client`. Ta asymetria wobec
  polars-bio (który konsumuje na P CPU bloku) zostaje i jest opisana w raporcie.

### 6.5 Warianty w benchu

- `ballista_flight_py`: indeks shared, strona mniejsza, odbiorca Python.
- `ballista_flight_rs`: indeks shared, strona mniejsza, odbiorca Rust.
- `ballista` (tryb A) zostaje jako punkt odniesienia „samo liczenie”. Koszt dostarczenia =
  czas wariantu flight minus czas `ballista`.
- Rozgrzewka liczy sumę kontrolną po stronie odbiorcy, a przebiegi mierzone tylko liczą,
  tak jak w trybie A.
- Nieważna rozgrzewka unieważnia komórkę; swap unieważnia przebieg.
- Raport dostaje style nowych wariantów.

### 6.6 Seria `bench/conf/result_delivery.yaml`

- Scenariusze: 31, jak w `index_once`; P = 1, 2, 4, 8.
- Warianty: `polars_bio`, `ballista`, `ballista_flight_py`, `ballista_flight_rs`.
- Rozgrzewka i 5 rund; przebiegi kontrolne jak w `index_once`.
- Pominięcia z `index_once`: polars-bio overlap 7-8 przy P = 8 (pamięć).
- Szacowany czas: ok. 5–6 h.

### 6.7 Dokumentacja

- `TECHNICAL.md`:
  - nowa sekcja „Result delivery”;
  - nowe przejścia w „Copy audit”: kodowanie IPC paczki (kopia), przesył, dekodowanie
    u odbiorcy.
- README obu repozytoriów: tryb `stream` i nowe warianty.

## 7. Testy

- Koder: `ResultStreamExec` przechodzi kodowanie i dekodowanie bez zmian.
- Tryb `stream` na danych testowych, oba odbiorcy: liczba wierszy i suma kontrolna równe trybowi
  A i wyroczni polars-bio, dla każdej z 5 operacji.
- Odbiorca nieosiągalny: zapytanie kończy się błędem w rozsądnym czasie, bez zawieszenia.
- Drugi strumień dla tej samej partycji: błąd przebiegu.
- Plan: w trybie `stream` nie ma `ShuffleWriterExec` z danymi wyniku, tylko P wierszy
  podsumowania.
- genomics-engines-bench: runner Pythona na danych testowych; konfiguracja i warianty.

## 8. Ryzyka

- **Ponowienia zadań w Balliście** dublowałyby wiersze. Odbiorca to wykrywa (6.2).
- **Odbiorca w Pythonie jako wąskie gardło.** To oczekiwane i jest częścią pomiaru.
- **Pamięć:** P strumieni w locie zajmuje okna HTTP/2 (rzędu MB na strumień), więc mieści się
  w 5 GB.
- **Zgodność `tonic`:** `arrow-flight` 59.3.2 używa tej samej linii `tonic` 0.14 co Ballista.

## 9. Do decyzji budowniczego

- Nazwy typów i plików oraz format deskryptora `do_put`.
- Limity czasu połączenia i oczekiwania na strumienie.
- Rozmiary okien HTTP/2 (domyślne, jeśli wystarczą).
- Sposób przekazania trybu odbiorcy (count albo checksum) z konfiguracji serii do runnera.
- Organizacja testów i czy plan `EXPLAIN ANALYZE` w trybie `stream` jest potrzebny.

## 10. Co pokaże wynik

| Porównanie | Co mówi |
|---|---|
| `polars_bio` wobec `ballista_flight_py` | uczciwe „policz i dostarcz do Pythona” |
| `ballista_flight_rs` | możliwości silnika i transportu bez Pythona |
| `ballista` (tryb A) | samo liczenie; różnica wobec wariantów flight = koszt dostarczenia |
