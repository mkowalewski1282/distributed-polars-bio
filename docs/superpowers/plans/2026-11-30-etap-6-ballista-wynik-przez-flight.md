# Etap 6 — Ballista: dostarczenie wyniku przez Arrow Flight — plan wdrożenia

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dodać tryb wyniku `stream`. Zadania ostatniego etapu Ballisty wysyłają paczki wyniku przez Arrow Flight do klienta w trakcie liczenia. Odbiorca jest w Rust (`bench_client`) albo w Pythonie (runner benchu). Na koniec zmierzyć to w serii `result_delivery` obok polars-bio i trybu A.

**Architecture:**
- Nowy moduł transportu `flight_stream.rs` (nadawca + serwer odbiorcy) w ballista-genomics.
- Węzeł `ResultStreamExec` w miejscu `ResultSinkExec`: przemianowuje kolumny na schemat znormalizowany bez kopii, wysyła paczki przez `do_put` i emituje jeden wiersz `{rows, checksum = null}`.
- Klient rozróżnia przesłane strumienie po tokenie i partycji; zdublowany strumień albo obcy token oznacza błąd.
- `bench_client` ma odbiorcę wbudowanego (Rust) albo zewnętrznego (`--stream-to`). Nowy runner benchu w Pythonie stawia serwer `pyarrow.flight` i wywołuje `bench_client` jako nadawcę zapytania.

**Tech Stack:**
- Rust (edition 2024), Ballista 55.0.0, DataFusion `=55.2.0`;
- `arrow-flight` 59.3.2 i `tonic` 0.14 w wersjach, które już są w `Cargo.lock`;
- Python 3.12 + uv + pytest, `pyarrow` 24 (`pyarrow.flight`), polars-bio 0.37 jako wyrocznia.

**Spec:** `docs/superpowers/specs/2026-11-30-etap-6-ballista-wynik-przez-flight-design.md` (monorepo, gałąź `etap-6`). Plan argumentuje ze speca, więc trzeba czytać oba.

**Repozytoria:**
- `R` = `/home/milosz/repos/ballista-genomics`: gałąź `result-stream` od `main` 227d0d7;
- `B` = `/home/milosz/repos/genomics-engines-bench`: gałąź `result-stream` od `main` 71596b0.

Ścieżki w zadaniach są względne do `R`, chyba że zaczynają się od `B/`.

## Global Constraints

- **Zero zmian** w Balliście 55.0.0, DataFusion `=55.2.0` i polars-bio 0.37.0. Bez nowych łatek logiki w `vendor/`.
- `arrow-flight = "59.3.2"` jako bezpośrednia zależność `R`; `tonic` w linii, której używa Ballista (0.14). Bez nowych wersji `arrow`.
- Przesył bez kompresji (Arrow IPC), bez dysku. Wyniku nie buforuje się w całości ani na executorze, ani u odbiorcy. Kanał nadawcy jest ograniczony: `STREAM_CHANNEL_CAPACITY = 2` paczki.
- Odbiorca: `127.0.0.1:0` (port efemeryczny), adres w formie `grpc://127.0.0.1:<port>`; token strumienia `u64` losowany przez klienta.
- Limity czasu: `STREAM_CONNECT_TIMEOUT = 5 s` (połączenie nadawcy), `STREAM_FINISH_TIMEOUT = 30 s` (odbiorca czeka na zamknięcie strumieni po zakończeniu zapytania).
- `R` i `B` w całości po angielsku: kod, komentarze, dokumentacja, commity. Commity bez stopek współautorstwa.
- `CARGO_BUILD_JOBS=1`. Zielone przed każdym commitem:
  - w `R`: `cargo test --lib --locked` i `uv run pytest -m "not real_data" -x -q`;
  - w `B`: `uv run pytest -m "not real_data" -q`.
- Dokumentacja i commity opisują wyłącznie stan techniczny projektu.
- Seria (Task 7) z pełną checklistą RAM: zamknięty VS Code, `.wslconfig` 5 GB, swap oznacza przebieg nieważny. Uruchamia ją użytkownik z Windows Terminal.

## Review Focus

1. **Pusta partycja wyniku** (np. overlap 1-2 przy P = 8, w części zadań 0 wierszy) ma dać strumień z samym schematem; odbiorca liczy 0, nic nie wisi. → testy w Task 2 i Task 3.
2. **Odbiorca znika w połowie strumienia** (runner zabity, połączenie zerwane) ma skończyć zapytanie błędem w ≤ 30 s; executory nie wiszą na pełnym kanale. → test w Task 4.
3. **Obcy albo stary strumień** (token innego przebiegu przy klastrze używanym przez cały blok) ma zostać odrzucony i nie doliczony. → test w Task 2.
4. **Ponowienie zadania po częściowej wysyłce** (drugi strumień dla tej samej partycji) ma skończyć przebieg błędem, bez cichego dublowania. → test w Task 2 (odbiorca Rust) i Task 5 (odbiorca Python).
5. **Typy kolumn wyniku** (`Utf8View`/`Utf8`, `Int32`/`Int64` z DataFusion 55) muszą dać w odbiorcy w Pythonie tę samą sumę kontrolną co referencja polars-bio. → test w Task 5 na danych testowych.

## Sposób wykonania i punkty kontrolne

Recenzje wykonuje świeży podagent `general-purpose`, model Opus, **tylko odczyt**: bez edycji, commitów, budowania i pomiarów. Dostaje zakres commitów oraz ścieżki speca i planu. Po raporcie są poprawki, a dopiero potem następne zadanie.

1. **Po Task 4: cała gałąź `R`** (effort `xhigh`):
   - czy nadawca nie buforuje wyniku i ma ograniczony kanał;
   - czy błędy połączenia i zerwania kończą zapytanie bez zawieszenia;
   - czy dedup i token są sprawdzane przed doliczeniem;
   - czy nic w Balliście/DataFusion nie jest zmienione;
   - czy audyt kopii w `TECHNICAL.md` zgadza się z kodem.
2. **Po Task 6, przed serią: `R` + `B`** (effort `xhigh`): poprawność zegara obu odbiorców względem speca 6.3–6.4, komendy wariantów, walidacja w rozgrzewce.

---

### Task 1: Tryb `stream` w opcjach zapytania i w CLI `bench_client`

**Files:**
- Modify: `src/dist_options.rs`: `ResultMode`, `DistOptions`, kodowanie.
- Modify: `src/bin/bench_client.rs`: parsowanie `--result-mode`, `--stream-to`, `--stream-token`; usage.
- Test: `src/dist_options.rs` (moduł `tests`), `tests/test_result_modes.py`.

**Interfaces:**
- Produces:
  - `ResultMode::Stream` (tag 3); `ResultMode::as_str() == "stream"`.
  - `ResultMode::returns_summary(self) -> bool`: `true` dla `Count`, `Checksum`, `Stream`. Klient wybiera wtedy `Scenario::result_mode_sql()`.
  - `ResultMode::is_mode_a()` bez zmian: tylko `Count`/`Checksum`.
  - `pub struct StreamEndpoint { pub url: String, pub token: u64 }`.
  - `DistOptions.stream_endpoint: Option<StreamEndpoint>` i `DistOptions::with_stream_endpoint(StreamEndpoint) -> Self`.
  - `DistOptions::validate(&self) -> datafusion::common::Result<()>`: `Stream` bez adresu, albo adres bez prefiksu `grpc://`, to `DataFusionError::Plan`.
  - CLI `bench_client`:
    - `--result-mode full|count|checksum|stream-count|stream-checksum`;
    - `--stream-to <URL>` razem z `--stream-token <HEX u64>` (oba albo żaden, tylko przy `stream-*`).
  - `pub enum ReceiveMode { Count, Checksum }` w `src/dist_options.rs`, obok `ResultMode`. Określa, jak odbiorca traktuje paczki, i nie jest częścią payloadu. Parsowanie: `stream-count` → `Count`, `stream-checksum` → `Checksum`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn stream_mode_and_endpoint_round_trip() {
    let o = DistOptions::from_lookup(|_| None).unwrap()
        .with_result_mode(ResultMode::Stream)
        .with_stream_endpoint(StreamEndpoint { url: "grpc://127.0.0.1:4000".into(), token: 0xfeed });
    let mut buf = Vec::new();
    o.encode(&mut buf);
    assert_eq!(DistOptions::decode(&buf, &mut 0).unwrap(), o);
    assert!(o.validate().is_ok());
}

#[test]
fn stream_mode_without_endpoint_is_a_plan_error() {
    let o = DistOptions::from_lookup(|_| None).unwrap().with_result_mode(ResultMode::Stream);
    assert!(o.validate().unwrap_err().to_string().contains("stream"));
}

#[test]
fn returns_summary_covers_mode_a_and_stream() {
    assert!(!ResultMode::Full.returns_summary());
    assert!(ResultMode::Count.returns_summary() && ResultMode::Stream.returns_summary());
    assert!(!ResultMode::Stream.is_mode_a());
}
```

W `tests/test_result_modes.py` dopisz `test_stream_cli_usage_errors`, sparametryzowany. Każdy przypadek daje kod wyjścia 2 i fragment komunikatu na stderr:
- `--stream-to grpc://127.0.0.1:1` bez `--stream-token` → `"--stream-token"`;
- `--stream-to …` przy `--result-mode count` → `"--stream-to"`;
- `--stream-token zz` → `"--stream-token"`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --lib --locked dist_options && uv run pytest tests/test_result_modes.py -k stream_cli -q`
Expected: błędy kompilacji (brak `ResultMode::Stream`, `StreamEndpoint`), a testy pytest FAIL.

- [ ] **Step 3: Implement**

Kodowanie: po `index_dir` dopisz bajt obecności adresu, potem `write_str(url)` i `token` (u64 LE). `from_tag(3)` daje `Stream`. `bench_client` zamienia `stream-*` na `ResultMode::Stream` plus `ReceiveMode`; mapa trybów ma żyć w jednej funkcji parsującej.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test --lib --locked && uv run pytest -m "not real_data" -x -q`
Expected: wszystko PASS.

- [ ] **Step 5: Commit**

```bash
git add src/dist_options.rs src/bin/bench_client.rs tests/test_result_modes.py
git commit -m "Add result mode stream with a client endpoint and token in the query options"
```

### Task 2: Transport Flight: nadawca i odbiorca (`src/flight_stream.rs`)

**Files:**
- Create: `src/flight_stream.rs`
- Modify: `Cargo.toml` (`arrow-flight = "59.3.2"`, `tonic` z wersją z `Cargo.lock`), `src/lib.rs` (moduł i wpis w spisie modułów).
- Test: `src/flight_stream.rs` (moduł `tests`, `#[tokio::test]`).

**Interfaces:**
- Consumes: `StreamEndpoint`, `ReceiveMode` (Task 1), `Checksum` (`src/checksum.rs`), `DistOp`.
- Produces:
  - `pub struct StreamReceiver`:
    - `pub async fn start(op: DistOp, mode: ReceiveMode, token: u64) -> Result<StreamReceiver>`: bind `127.0.0.1:0`, serwer `tonic` z `FlightServiceServer`; zaimplementowane tylko `do_put`, reszta zwraca `Status::unimplemented`;
    - `pub fn endpoint(&self) -> StreamEndpoint`;
    - `pub async fn finish(self, expected_rows: u64) -> Result<ReceivedSummary>`: czeka, aż nie będzie otwartych strumieni (≤ `STREAM_FINISH_TIMEOUT`), sprawdza `rows == expected_rows` i brak błędów, zamyka serwer.
  - `pub struct ReceivedSummary { pub rows: u64, pub checksum: Option<Checksum>, pub streams: usize, pub first_batch: Option<Instant>, pub last_batch: Option<Instant> }`.
  - `pub async fn send_stream(endpoint: &StreamEndpoint, partition: usize, partitions: usize, schema: SchemaRef, batches: impl Stream<Item = Result<RecordBatch>> + Send + 'static) -> Result<u64>`:
    - zwraca liczbę wysłanych wierszy;
    - deskryptor `FlightDescriptor::new_path([format!("{token:016x}"), partition.to_string(), partitions.to_string()])`;
    - kodowanie `FlightDataEncoderBuilder` bez kompresji;
    - połączenie z limitem `STREAM_CONNECT_TIMEOUT`;
    - koniec następuje dopiero po odpowiedzi serwera na `do_put` (serwer odpowiada po skonsumowaniu całego strumienia).
- Zasady odbiorcy:
  - obcy token → `Status::permission_denied`;
  - drugi strumień dla tej samej partycji → `Status::already_exists`;
  - oba przypadki zapisywane jako błąd, przez który `finish` zwraca `Err` z nazwą przyczyny („foreign token”, „duplicate stream for partition N”);
  - paczka jest liczona albo podana do `Checksum::update`, a potem porzucana.

- [ ] **Step 1: Write the failing tests**

Testy (pomocnicza paczka: schemat znormalizowany overlap, kilka wierszy):
- `receiver_counts_rows_of_all_partitions`: 3 × `send_stream` po 2 paczki → `summary.rows == 6 × n`, `summary.streams == 3`.
- `receiver_checksum_equals_checksum_of_sent_batches`: `ReceiveMode::Checksum`, `summary.checksum.unwrap().hex()` == `Checksum` policzony bezpośrednio na tych samych paczkach.
- `receiver_accepts_an_empty_stream`: strumień z samym schematem → `rows == 0`, `streams == 1`, `finish(0)` jest `Ok`.
- `receiver_rejects_a_foreign_token`: `send_stream` z tokenem +1 zwraca `Err`; `finish` zwraca `Err` zawierający `"foreign token"`.
- `receiver_rejects_a_second_stream_for_a_partition`: dwa razy partycja 0 → drugi `send_stream` zwraca `Err`, `finish` zwraca `Err` zawierający `"duplicate stream for partition 0"`.
- `finish_reports_a_row_mismatch`: `finish(expected + 1)` zwraca `Err` zawierający `"rows"`.
- `send_to_an_unreachable_endpoint_fails_within_the_connect_timeout`: port bez serwera → `Err` w czasie < 10 s.

- [ ] **Step 2: Run tests to verify they fail**

Run: `CARGO_BUILD_JOBS=1 cargo test --lib --locked flight_stream`
Expected: błąd kompilacji (brak modułu).

- [ ] **Step 3: Implement the module per Interfaces**

Serwer: `serve_with_incoming_shutdown` z `TcpListenerStream` i `oneshot` do zamknięcia. Licznik otwartych strumieni plus `Notify` do `finish`. Nadawca: kanał `mpsc` o pojemności `STREAM_CHANNEL_CAPACITY` między wejściem a strumieniem żądania `do_put`. Błąd wejścia przerywa wysyłkę i jest zwracany.

- [ ] **Step 4: Run tests to verify they pass**

Run: `CARGO_BUILD_JOBS=1 cargo test --lib --locked`
Expected: PASS, w tym 7 nowych testów.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock src/flight_stream.rs src/lib.rs
git commit -m "Add the Flight result transport: a streaming sender and a validating receiver"
```

### Task 3: `ResultStreamExec`: węzeł, koder i miejsce w planie

**Files:**
- Create: `src/result_stream.rs`
- Modify:
  - `src/result_sink.rs`: wydziel `pub(crate) struct RenamedColumns` z `KeyColumns`, czyli przemianowanie listy par (źródło, cel) bez kopii; sink używa go dla kluczy;
  - `src/bio_phys_codec.rs`: `TAG_RESULT_STREAM`, `encode_result_stream`, `decode_result_stream`;
  - `src/dist_provider.rs`: wstawienie węzła przy `ResultMode::Stream` i wywołanie `options.validate()` przy planowaniu;
  - `src/lib.rs`.
- Test: `src/result_stream.rs` (moduł `tests`), `src/bio_phys_codec.rs` (test kodera).

**Interfaces:**
- Consumes: `send_stream`, `StreamReceiver` (Task 2); `StreamEndpoint`, `ReceiveMode` (Task 1); `normalized_columns`, `result_mode_schema`, `NormalizedColumns` (`result_sink.rs`).
- Produces: `pub struct ResultStreamExec`:
  - `pub fn try_new(input: Arc<dyn ExecutionPlan>, op: DistOp, columns: NormalizedColumns, endpoint: StreamEndpoint) -> Result<Self>`;
  - schemat = `result_mode_schema()`; partycjonowanie = to z wejścia;
  - `execute(p)` przemianowuje każdą paczkę na pełny schemat znormalizowany (`RenamedColumns` dla wszystkich par `columns`), wysyła przez `send_stream(endpoint, p, partitions, …)` i emituje jedną paczkę `{rows: n, checksum: null}`;
  - metryki: `output_rows`, `bytes_sent` (suma `get_array_memory_size` wysłanych paczek), `send_time`;
  - `DisplayAs`: `ResultStreamExec: op=<op>`.

- [ ] **Step 1: Write the failing tests**

- `stream_exec_delivers_every_partition_to_the_receiver`:
  - `DataSourceExec` z `MemorySourceConfig`, 3 partycje (w tym jedna pusta), znormalizowane kolumny overlap;
  - `StreamReceiver::start(Overlap, Checksum, token)`;
  - `collect` węzła daje 3 wiersze, a ich suma `rows` równa się liczbie wierszy wejścia;
  - `finish(total)` jest `Ok`, `summary.streams == 3`;
  - suma kontrolna odbiorcy równa się sumie kontrolnej `ResultSinkExec` w trybie `Checksum` na tym samym wejściu.
- `stream_exec_fails_when_the_receiver_is_unreachable`: `collect` zwraca `Err` w < 10 s.
- `result_stream_exec_round_trips_through_the_codec`: kodowanie i dekodowanie przez `BioPhysicalCodec` zachowuje op, kolumny, `url` i `token`; `DisplayAs` bez zmian.
- `stream_mode_plan_has_the_stream_sink_on_top`: plan `DistBioProvider::scan` przy `ResultMode::Stream` ma na szczycie `ResultStreamExec`, a pod nim nie ma `ResultSinkExec`. Wzoruj się na istniejącym teście planu trybu A.

- [ ] **Step 2: Run tests to verify they fail**

Run: `CARGO_BUILD_JOBS=1 cargo test --lib --locked result_stream bio_phys_codec`
Expected: błąd kompilacji (brak `ResultStreamExec`).

- [ ] **Step 3: Implement per Interfaces**

- [ ] **Step 4: Run tests to verify they pass**

Run: `CARGO_BUILD_JOBS=1 cargo test --lib --locked && uv run pytest -m "not real_data" -x -q`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/result_stream.rs src/result_sink.rs src/bio_phys_codec.rs src/dist_provider.rs src/lib.rs
git commit -m "Stream the result of the last stage to the client with ResultStreamExec"
```

### Task 4: `bench_client` w trybie `stream`, testy integracyjne i dokumentacja `R`

**Files:**
- Modify: `src/bin/bench_client.rs` (`run_stream`), `TECHNICAL.md` (nowa sekcja „Result delivery (mode stream)” i wiersze w „Copy audit”), `README.md` (tryby wyniku).
- Test: `tests/test_result_modes.py`, `tests/support/flight_receivers.py` (nowe: odbiorcy testowi w `pyarrow.flight`).

**Interfaces:**
- Consumes: Task 1–3.
- Produces, raport JSON `bench_client` w trybie `stream-*`:
  - pola jak w trybie A;
  - `extra.result_mode` = `"stream-count"` albo `"stream-checksum"`;
  - `extra.receiver` = `"rust"` albo `"external"`;
  - `extra.t_submit_unix` (sekundy epoki, w chwili `t0` przed `ctx.sql`);
  - `extra.t_done_unix` (koniec zapytania Ballisty);
  - `extra.stream_rows` (suma `rows` zadań).
- Odbiorca wbudowany (bez `--stream-to`):
  - `rows` i `checksum` pochodzą od odbiorcy po `finish(stream_rows)`;
  - `phases.first_batch_s` = pierwsza odebrana paczka − `t0`;
  - `t_total_s` = max(koniec zapytania, ostatnia paczka) − `t0`.
- Odbiorca zewnętrzny (`--stream-to URL --stream-token HEX`):
  - `rows = stream_rows`, `checksum = null`;
  - `t_total_s` = koniec zapytania − `t0` (zegar runnera liczy osobno, Task 5).

- [ ] **Step 0: Check the test dependency**

Run: `uv run python -c "import pyarrow.flight"`
Expected: brak błędu (pyarrow 24 ma Flight).

- [ ] **Step 1: Write the failing tests**

- `test_stream_modes_match_full[op]`, dla każdej z 5 operacji, odbiorca Rust:
  - `stream-count`: `rows == full.rows`, `checksum is None`;
  - `stream-checksum`: `checksum == full.checksum`;
  - `extra.receiver == "rust"`.
- `test_stream_to_external_receiver`: `CountingReceiver` z `tests/support/flight_receivers.py` (serwer `pyarrow.flight`, sprawdza token, liczy wiersze) plus `--stream-to`:
  - liczba wierszy odbiorcy == `report.rows` == `full.rows`;
  - `extra.receiver == "external"`;
  - `t_submit_unix <= t_done_unix`.
- `test_stream_to_unreachable_endpoint_fails_fast`: `--stream-to grpc://127.0.0.1:<wolny port>` → kod 1, czas < 30 s.
- `test_stream_receiver_closing_mid_stream_fails`: `FailingReceiver` zrywa po pierwszej paczce → kod 1, czas < 30 s.
- `test_stream_explain_shows_the_stream_sink`: `--explain-analyze` przy `stream-count` → tekst zawiera `ResultStreamExec`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `CARGO_BUILD_JOBS=1 cargo build --bins && uv run pytest tests/test_result_modes.py -k stream -q`
Expected: FAIL (brak `run_stream`; tryb nieobsługiwany).

- [ ] **Step 3: Implement `run_stream(scenario: &Scenario, options: DistOptions, receive: ReceiveMode, external: Option<StreamEndpoint>) -> Result<Report>`**

Token losowy (`rand` nie jest potrzebny: wystarczy hash czasu i pid, jak `query_id`). `Report` dostaje pole `extra: serde_json::Map` albo równoważne, żeby dopisać pola strumienia bez zmiany trybów A i `full`. `explain` przy `stream-*` uruchamia wbudowanego odbiorcę na czas zapytania.

- [ ] **Step 4: Document**

- `TECHNICAL.md`, sekcja „Result delivery (mode stream)”:
  - ścieżka: węzeł → `do_put` → odbiorca;
  - token i deduplikacja;
  - ograniczony kanał i kontrola przepływu HTTP/2;
  - limity czasu;
  - jeden strumień w merge.
- „Copy audit”: trzy nowe wiersze z plikiem i linią:
  - przemianowanie bez kopii;
  - kodowanie IPC (kopia do komunikatu);
  - dekodowanie u odbiorcy.
- `README.md`: tabela trybów wyniku z `stream-count` i `stream-checksum` oraz opcjami `--stream-to` i `--stream-token`.

- [ ] **Step 5: Run the full suite**

Run: `CARGO_BUILD_JOBS=1 cargo test --locked && uv run pytest -m "not real_data" -q`
Expected: wszystko PASS.

- [ ] **Step 6: Commit**

```bash
git add src/bin/bench_client.rs tests/test_result_modes.py tests/support/flight_receivers.py TECHNICAL.md README.md
git commit -m "Deliver results through Flight in bench_client: a built-in Rust receiver or an external one"
```

**Punkt kontrolny 1:** recenzja całej gałęzi `R` (patrz wyżej) przed Task 5.

### Task 5: Runner z odbiorcą w Pythonie (`B/bench/runners/ballista_flight_runner.py`)

**Files:**
- Create: `B/bench/runners/ballista_flight_runner.py`, `B/tests/bench/fake_flight_client.py` (udawany `bench_client`: wysyła paczki do `--stream-to` i wypisuje JSON).
- Test: `B/tests/bench/test_ballista_flight_runner.py`, `B/tests/test_orchestrator_integration.py` (przypadek na prawdziwych binarkach).

**Interfaces:**
- Consumes:
  - CLI `bench_client` z Task 4 (`--result-mode stream-count --stream-to URL --stream-token HEX`; JSON z `extra.t_submit_unix`, `extra.t_done_unix`, `extra.stream_rows`);
  - `bench.checksum.Checksum`;
  - `bench.runners.common` (`scenario_parser`, `parse_scenario`, `add_result_mode`, `report_line`, `main_guard`).
- Produces:
  - `python -m bench.runners.ballista_flight_runner <scenariusz> --result-mode count|checksum --bench-client PATH`, uruchamiany z cwd = katalog `R` i środowiskiem `bench_client`;
  - wypisuje `report_line(...)`;
  - `phases.first_batch_s` = pierwsza paczka − `t_submit_unix`;
  - `t_total_s` = max(ostatnia paczka, `t_done_unix`) − `t_submit_unix`;
  - `extra = {"result_mode": <mode>, "receiver": "python", "target_partitions": …}`;
  - `peak_rss_bytes` = max RSS runnera (`resource.getrusage`) + `peak_rss_bytes` z raportu `bench_client`.
- Odbiorca:
  - `class FlightReceiver(pyarrow.flight.FlightServerBase)` z `do_put` liczącym w pętli `for chunk in reader` (jak runner polars-bio);
  - obcy token albo drugi strumień tej samej partycji rzuca `FlightServerError` i zapisuje błąd;
  - runner kończy z kodem 1, gdy: jest zapisany błąd, `rows != extra.stream_rows`, albo `bench_client` skończył z kodem ≠ 0.

- [ ] **Step 1: Write the failing tests**

Testy z `fake_flight_client.py`:
- `test_runner_counts_rows_and_reports_timing`: `rows == wysłane`, `first_batch_s <= t_total_s`, `extra.receiver == "python"`.
- `test_runner_checksum_matches_checksum_of_sent_batches`: tryb `checksum`.
- `test_runner_fails_on_a_duplicate_partition_stream`: kod 1, stderr zawiera `"duplicate"`.
- `test_runner_fails_when_client_rows_differ_from_received`: udawany klient zgłasza +1 → kod 1, stderr zawiera `"rows"`.
- `test_runner_fails_when_the_client_fails`: udawany klient kończy kodem 1 → kod 1.

Test integracyjny `test_flight_runner_matches_reference_on_fixture[op]`, ze znacznikiem i klastrem jak w istniejących testach integracyjnych: dla każdej z 5 operacji na danych testowych `rows` i `checksum` (tryb `checksum`) równe referencji polars-bio.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd B && uv run pytest tests/bench/test_ballista_flight_runner.py -q`
Expected: FAIL (brak modułu).

- [ ] **Step 3: Implement per Interfaces**

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd B && uv run pytest -m "not real_data" -q`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add bench/runners/ballista_flight_runner.py tests/bench/fake_flight_client.py tests/bench/test_ballista_flight_runner.py tests/test_orchestrator_integration.py
git commit -m "Add a Ballista runner that receives the streamed result in Python"
```

### Task 6: Warianty `ballista_flight_py` i `ballista_flight_rs` w benchu

**Files:**
- Modify:
  - `B/bench/config.py`: `VARIANTS`, `VARIANT_ENV`, nowe `VARIANT_DELIVERY`, walidacja serii;
  - `B/bench/engines.py`: `BallistaEngine(delivery=…)`, `command`, `explain_command`, `make_engine`;
  - `B/bench/report.py`: `VARIANT_STYLE`;
  - `B/bench/preflight.py`: import `pyarrow.flight` przy `ballista_flight_py`;
  - `B/README.md`: tabela wariantów;
  - submoduł `B/engines/ballista-genomics` przesunięty na czubek `R/result-stream`.
- Test: `B/tests/bench/test_config.py`, `B/tests/bench/test_engines.py`, `B/tests/bench/test_report.py`, `B/tests/bench/test_preflight.py`.

**Interfaces:**
- Consumes: runner z Task 5; tryby `bench_client` z Task 4.
- Produces:
  - `VARIANTS = ("polars_bio", "ballista", "ballista_local", "ballista_right", "ballista_flight_py", "ballista_flight_rs", "sail")`.
  - `VARIANT_ENV["ballista_flight_py"] == VARIANT_ENV["ballista_flight_rs"] == VARIANT_ENV["ballista"]`.
  - `VARIANT_DELIVERY: dict[str, str] = {"ballista_flight_py": "python", "ballista_flight_rs": "rust"}`.
  - `BallistaEngine.command(scenario, result_mode)` przy `result_mode` ∈ {`count`, `checksum`}:
    - `delivery == "rust"` → `bench_client … --result-mode stream-<result_mode>` na CPU `system`;
    - `delivery == "python"` → `python -m bench.runners.ballista_flight_runner … --result-mode <result_mode> --bench-client <ścieżka bench_client>` na CPU `system`, z tym samym środowiskiem i cwd.
  - `explain_command` zwraca `None` dla wariantów z `delivery`.
  - Seria z `result_mode: full` i wariantem flight to `ConfigError` z komunikatem zawierającym `"result_mode a"`.

- [ ] **Step 1: Write the failing tests**

- `test_flight_variants_share_the_ballista_environment`.
- `test_flight_variant_in_a_full_series_is_a_config_error`.
- `test_rust_delivery_command_uses_stream_mode`: argv zawiera `--result-mode` i `stream-count` (pomiar) albo `stream-checksum` (rozgrzewka), a na początku `taskset -c` z CPU systemowymi.
- `test_python_delivery_command_runs_the_flight_runner`: argv zawiera `-m`, `bench.runners.ballista_flight_runner`, `--bench-client`.
- `test_every_variant_has_a_report_style`: `set(VARIANT_STYLE) >= set(VARIANTS)`.
- `test_preflight_requires_pyarrow_flight_for_the_python_receiver`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd B && uv run pytest tests/bench/test_config.py tests/bench/test_engines.py tests/bench/test_report.py tests/bench/test_preflight.py -q`
Expected: FAIL.

- [ ] **Step 3: Implement per Interfaces; move the submodule**

Run: `cd B/engines/ballista-genomics && git fetch /home/milosz/repos/ballista-genomics result-stream && git checkout FETCH_HEAD`, potem `cd B && git add engines/ballista-genomics`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd B && uv run pytest -m "not real_data" -q`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add bench/config.py bench/engines.py bench/report.py bench/preflight.py README.md engines/ballista-genomics tests/bench
git commit -m "Add the ballista_flight_py and ballista_flight_rs variants; move the submodule to result-stream"
```

**Punkt kontrolny 2:** recenzja `R` + `B` (patrz wyżej) przed Task 7.

### Task 7: Seria `result_delivery`

**Files:**
- Create: `B/bench/conf/result_delivery.yaml`
- Modify: `B/README.md` (sekcja serii: polecenie, warianty, szacowany czas)
- Test: `B/tests/bench/test_config.py`

**Interfaces:**
- Consumes: warianty z Task 6.
- Produces: konfiguracja serii:
  - `series: result_delivery`;
  - 31 scenariuszy z `index_once.yaml`, w tej samej kolejności;
  - `variants: [polars_bio, ballista, ballista_flight_py, ballista_flight_rs]`;
  - `parallelism: [1, 2, 4, 8]`, `repeats: 5`, `warmup: 1`, `control_repeats: 10`;
  - `settle_s: 3.0`, `seed: 20261130`, `result_mode: a`;
  - `skip`: polars-bio `overlap/7-8` przy P = 8 z powodem z `index_once.yaml`.

- [ ] **Step 1: Write the failing test**

`test_result_delivery_config_loads`: `load_config("bench/conf/result_delivery.yaml")` daje:
- 31 scenariuszy;
- 4 warianty;
- `cfg.result_mode == "a"`;
- `skip_reason(overlap 7-8, Block("polars_bio", 8))` niepuste.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd B && uv run pytest tests/bench/test_config.py -k result_delivery -q`
Expected: FAIL (brak pliku).

- [ ] **Step 3: Write the config and the README section**

- [ ] **Step 4: Run tests to verify they pass**

Run: `cd B && uv run pytest -m "not real_data" -q`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add bench/conf/result_delivery.yaml README.md tests/bench/test_config.py
git commit -m "Add the result-delivery measurement series"
```

- [ ] **Step 6: Build the release binaries of the submodule**

Run: `cd B/engines/ballista-genomics && CARGO_BUILD_JOBS=1 cargo build --release --bins`
Expected: `Finished release`. Preflight wariantu COITree przechodzi (`avx`).

- [ ] **Step 7: STOP — the user runs the series**

Przypomnij checklistę RAM: zamknięty VS Code i aplikacje w tle, `.wslconfig` 5 GB, przebieg ze swapem jest nieważny. Podaj polecenia do uruchomienia z Windows Terminal:

```bash
cd ~/repos/genomics-engines-bench
uv run python -m bench.orchestrator bench/conf/result_delivery.yaml
uv run python -m bench.report bench/results/result_delivery/<znacznik czasu>
```

Po serii: analiza według speca, sekcja 10 (`polars_bio` wobec `ballista_flight_py`; koszt dostarczenia = flight − `ballista`).
