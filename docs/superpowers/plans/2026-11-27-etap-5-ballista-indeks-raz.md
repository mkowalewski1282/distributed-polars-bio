# Etap 5 — Ballista: indeks budowany raz, równy podział, bez shuffle — plan wdrożenia

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Przebudować integrację Ballisty tak, żeby overlap, nearest, coverage i subtract liczyły się w jednym etapie z indeksem zbudowanym raz (lub raz na executor) i równo podzielonym, strumieniowo czytanym większym wejściem, a merge w dwóch fazach bez shuffle; zmierzyć to w trybie wyniku A.

**Architecture:** Wejście sondujące = standardowy `DataSourceExec` z własnym `FileSource` (`RowRangeParquetSource`) niosącym zakresy wierszy w naszym kodeku. Jeden węzeł `IndexedProbeExec` pobiera indeks z rejestru procesu: w trybie `shared` z pliku Arrow zbudowanego raz pod plikiem-blokadą, w trybie `local` budując go sam; deleguje do kerneli `datafusion-bio-function-ranges` (overlap przez łatkę „gotowa strona budująca”) albo do własnego strumieniowego subtract. `ResultSinkExec` liczy wiersze i addytywną sumę kontrolną przy danych.

**Tech Stack:** Rust (edition 2024), Ballista 55.0.0, DataFusion =55.2.0, arrow-ipc 59.3.2, zvendorowane `datafusion-bio-function-ranges` 0.25.0 i `coitrees` 0.4.0; Python 3.12 + uv + pytest (testy integracyjne, harness `genomics-engines-bench`), polars-bio 0.37 jako wyrocznia.

**Spec:** `docs/superpowers/specs/2026-11-27-etap-5-ballista-indeks-raz-design.md` (monorepo, gałąź `etap-5`). Plan argumentuje ze speca — czytać oba.

**Repozytoria:** `R` = `/home/milosz/repos/ballista-genomics` (praca na gałęzi `index-once` od `main`), `B` = `/home/milosz/repos/genomics-engines-bench` (gałąź `index-once` od `main`). Ścieżki w zadaniach są względne do `R`, chyba że zaczynają się od `B/`.

## Global Constraints

- Ballista 55.0.0, DataFusion `=55.2.0`; **zero zmian** w Balliście, DataFusion i paczce polars-bio; nic upstream.
- Łatki logiki tylko w `vendor/datafusion-bio-function-ranges` i tylko dwie: (1) `IntervalJoinExec` z gotową stroną budującą, (2) pożyczona pamięć tablic `NearestIntervalIndex`/`CountOverlapIndex`. Plus `vendor/coitrees` (repr(C), surowe części, pamięć pożyczona). Algorytmy bez zmian.
- Każde miejsce łatki logiki: komentarz `// LOGIC PATCH (ballista-genomics): <co i dlaczego>`; sekcja `## LOGIC PATCHES (not visibility-only)` na samym początku `vendor/PATCH.md`; odwołania w `TECHNICAL.md` i `README.md`.
- W `R` i `B` wszystko po angielsku (kod, komentarze, docs, commity); komunikaty commitów bez stopek współautorstwa.
- Budowanie na maszynie walidacyjnej: `CARGO_BUILD_JOBS=1` (mało RAM); profil dev bez debuginfo (jak dziś).
- Zielone przed każdym commitem: `cargo test --lib --locked`, `uv run pytest -m "not real_data" -x -q` (w `R`); w `B`: `uv run pytest -m "not real_data" -q`.
- Zmienne (wartości ze speca 6.7): `BIO_INDEX_MODE=shared|local` (domyślnie `shared`), `BIO_OVERLAP_INDEX_SIDE=smaller|right` (domyślnie `smaller`), `BIO_INDEX_DIR` (domyślnie katalog roboczy procesów klastra = cwd, **nie** `--work-dir` executora).
- Reguła podziału: `FILE_ALIGN_TOLERANCE = 0.001` (0,1%); poza nią zakresy wierszy równe ±1.
- Format pliku indeksu: magia `b"BGIDX001"`, `require_alignment = true`, nieskompresowany Arrow IPC.
- Dokumentacja i commity opisują wyłącznie stan techniczny projektu (bez odniesień do rozmów i uzgodnień poza kodem).
- Pomiar orientacyjny (Task 0) bez checklisty RAM; seria do pracy (Task 12) z pełną checklistą (zamknięty VS Code, `.wslconfig` 5 GB, swap = przebieg nieważny).

## Review Focus

1. **Wejście CSV** (małe dane testowe, `register_source`) — ma dalej działać: sonda dzielona po całych plikach standardowym skanem CSV, bez zakresów wierszy. → test w Task 1.
2. **Pliki z wieloma grupami wierszy, bez indeksu stron, P > liczba wierszy** — podział ma być poprawny (puste grupy dozwolone, wolniej bez indeksu stron, ale dobrze). → test w Task 1.
3. **Martwy budujący** (proces z blokadą ginie przed zapisem) — czekający kończą się czytelnym błędem po limicie czasu, nie wiszą. → test w Task 6.
4. **Pusta strona indeksowana / chromosom tylko po stronie sondującej** — indeks bez drzew, wynik poprawny (overlap 0 wierszy, coverage 0, nearest jak polars-bio). → testy w Task 7 i Task 8.
5. **Dwa różne zapytania pod rząd w tym samym klastrze** — rejestr nie oddaje starego indeksu, pamięć nie rośnie. → test w Task 7.

## Sposób wykonania i punkty kontrolne

Wykonanie: **Native** (superpowers:executing-plans), w nowej sesji. Trzy recenzje — każda przez
świeżego podagenta `general-purpose`, model Opus, **tylko odczyt** (bez edycji, commitów, budowania
i pomiarów), z zakresem commitów w `R`/`B` i ścieżkami do speca i planu. Raport → poprawki →
dopiero potem następne zadanie.

1. **Po Task 5 — łatki** (effort `high`): diff `vendor/`; czy algorytmy budowy i zapytań są
   nietknięte, czy każda zmiana ma `// LOGIC PATCH (ballista-genomics): …` i wpis w sekcji
   `LOGIC PATCHES` w `PATCH.md`, czy testy równoważności z Task 4–5 naprawdę porównują wyniki
   (a nie np. dwa razy tę samą ścieżkę).
2. **Po Task 7 — architektura** (effort `xhigh`): Task 1–7; czy plan overlap jest jednoetapowy,
   indeks budowany raz (`shared`) / raz na executor (`local`), sonda równo podzielona i czytana
   strumieniowo, brak danych w planie, brak kopii na ścieżce sonda → kernel → sink; czy dowody
   EXPLAIN w testach mierzą to, co twierdzą. Zanim wzorzec zostanie powielony w Task 8–10.
3. **Po Task 11, przed serią — cała gałąź** (effort `xhigh`): pełny przegląd `R` i `B` względem
   speca, w tym audyt kopii z `TECHNICAL.md` zestawiony z kodem.

---

### Task 0: Pomiar orientacyjny i wariant COITree (bez kodu produkcyjnego)

**Files:**
- Create (poza repo, nie commitować): `/tmp/claude-1000/.../scratchpad/spike/` — skrypt startu klastra i zapytania.
- Modify (tylko jeśli warianty się różnią): `R/.cargo/config.toml` (nowy), `R/TECHNICAL.md` (sekcja „Build configuration”).

**Interfaces:**
- Produces: liczba „ile zostaje z ~30 s” (liczba diagnostyczna, nie trafia do pracy); ustalony wariant COITree i flagi kompilacji używane od Task 1.

- [ ] **Step 1: Sprawdź wariant COITree w polars-bio i na maszynie**

Run:
```bash
SO=$(find /home/milosz/praca_magisterska/.venv -name "*.so" -path "*polars_bio*" | head -1)
strings "$SO" | grep -o 'coitrees-0\.4\.0/src/[a-z]*\.rs' | sort -u
grep -o -w 'avx2' /proc/cpuinfo | head -1
```
Expected: lista plików `avx.rs`/`nosimd.rs`/`neon.rs` obecnych w paczce; `avx2` jeśli CPU wspiera.

- [ ] **Step 2: Sprawdź wariant w naszym buildzie**

Run: `cd R && strings target/release/ballista_node | grep -o 'coitrees-0\.4\.0/src/[a-z]*\.rs' | sort -u` (zbuduj `CARGO_BUILD_JOBS=1 cargo build --release --bins`, jeśli brak).
Expected: ten sam plik co w Step 1. Jeśli inny — dodaj `R/.cargo/config.toml` z `[build] rustflags = ["-C", "target-feature=+avx2"]` (albo flagami odpowiadającymi paczce), przebuduj, powtórz Step 2, zapisz w `TECHNICAL.md` („COITree variant: avx, matching the polars-bio wheel”) i commit: `git commit -m "Build with the same COITree variant as the polars-bio wheel"`. Odnotuj użytkownikowi, czy dotyczy to wcześniejszych wyników.

- [ ] **Step 3: Pomiar orientacyjny overlap 8-7, P=8, bez dostarczania wyniku**

W scratchpadzie: binarka testowa (kopia `bench_client` z SQL `SELECT count(*) FROM (<scenario.sql()>)`), klaster: `ballista_node scheduler` + 8× `ballista_node executor --concurrent-tasks 1`, `BIO_TARGET_PARTITIONS=8`, dane `~/bench_data/databio-8p/ex-rna` × `ex-anno`. 3 przebiegi, mediana.
Expected: jedna liczba (s); przekazać użytkownikowi razem z dzisiejszymi ok. 30 s. Nic nie commitować.

---

### Task 1: Równy podział sondy — `RowRangeParquetSource` (prototyp ryzyka na coverage)

**Files:**
- Create: `src/row_range.rs`
- Modify: `src/lib.rs` (moduł), `src/bio_phys_codec.rs` (kodowanie `DataSourceExec` z naszym źródłem), `src/coverage_node.rs` (sonda coverage przez `row_range_scan`)
- Test: `src/row_range.rs` (`#[cfg(test)]`), `tests/test_row_range_split.py`, `tests/parquet_fixture.py` (parametry fixture)

**Interfaces:**
- Produces:
  - `pub const FILE_ALIGN_TOLERANCE: f64 = 0.001;`
  - `pub struct FileRows { pub path: String, pub rows: u64 }`
  - `pub struct RowSegment { pub file: usize, pub first_row: u64, pub rows: u64 }` (`file` = indeks w `&[FileRows]`)
  - `pub fn read_file_rows(paths: &[String]) -> Result<Vec<FileRows>>` (stopki Parquetu)
  - `pub fn split_rows(files: &[FileRows], parts: usize) -> Vec<Vec<RowSegment>>`
  - `pub fn row_range_scan(table: &TableRef, parts: usize, projection: Option<&Vec<usize>>) -> Result<Arc<dyn ExecutionPlan>>` — dla Parquetu `DataSourceExec` + `FileScanConfig` (P grup) + `RowRangeParquetSource`; dla CSV standardowy skan z P grupami całych plików.
  - `pub struct RowRangeParquetSource` (impl `FileSource`): `create_file_opener(.., partition)` opakowuje opener `ParquetSource` i dla plików z niepełnym zakresem wstawia `ParquetRowSelection` (DF55 `opener/mod.rs:1654-1682`); `repartitioned()` → `Ok(None)`; `try_to_proto` domyślne (`Ok(None)`). Jeśli `ParquetSource` w DF55 używa `create_morselizer`, wrapper musi opakować także tę ścieżkę.
  - Kodek: `BioRangesPhysicalCodec` koduje/dekoduje `DataSourceExec` z `RowRangeParquetSource` (ścieżki, schemat, projekcja, `Vec<Vec<RowSegment>>`).

- [ ] **Step 1: Testy jednostkowe podziału**

```rust
#[test] fn files_within_tolerance_split_by_whole_files() {
    // 8 plików po 149_285..=149_287 wierszy, P=4 → 4 grupy po 2 całe pliki, bez RowSelection
    let g = split_rows(&files(&[149_285,149_286,149_287,149_285,149_285,149_286,149_287,149_285]), 4);
    assert!(g.iter().all(|grp| grp.len() == 2 && grp.iter().all(|s| s.first_row == 0)));
}
#[test] fn uneven_p_splits_rows_plus_minus_one() {
    let g = split_rows(&files(&[100; 8]), 3); // 800 wierszy
    let sizes: Vec<u64> = g.iter().map(|grp| grp.iter().map(|s| s.rows).sum()).collect();
    assert_eq!(sizes.iter().sum::<u64>(), 800);
    assert!(sizes.iter().max().unwrap() - sizes.iter().min().unwrap() <= 1);
}
#[test] fn more_parts_than_rows_gives_empty_groups() {
    let g = split_rows(&files(&[2, 1]), 5);
    assert_eq!(g.len(), 5);
    assert_eq!(g.iter().map(|grp| grp.iter().map(|s| s.rows).sum::<u64>()).sum::<u64>(), 3);
}
#[test] fn segments_cover_every_row_exactly_once() { /* dla P ∈ 1..=9 i rozmiarów losowych: suma = total, brak nakładek, rosnące first_row w pliku */ }
```

- [ ] **Step 2: Uruchom — FAIL** (`cargo test --lib row_range` → brak modułu).

- [ ] **Step 3: Zaimplementuj `split_rows`, `read_file_rows` w `src/row_range.rs`**

Reguła: policz podział po całych plikach (zachłannie, kolejne pliki do grup w kolejności ścieżek); jeśli `(max-min)/średnia ≤ FILE_ALIGN_TOLERANCE` — zwróć go; inaczej granice `k·total/P` (zaokrąglenie w dół) zamienione na odcinki per plik.

- [ ] **Step 4: Uruchom — PASS** (`cargo test --lib row_range`).

- [ ] **Step 5: Test integracyjny (Python) — coverage na nowej sondzie**

`tests/test_row_range_split.py`:
- `test_coverage_matches_polars_bio_with_row_ranges[P]` dla `BIO_TARGET_PARTITIONS ∈ {2, 3, 4}`: `bench_client --op coverage` na `parquet_dirs` (fixture rozszerzony do `n_files=8`) = `parquet_expected["coverage"]`.
- `test_multi_row_group_without_page_index[P]`: `write_parts(..., n_files=2, row_group_size=3, write_page_index=False)`, P ∈ {3, 7}: wynik = polars-bio (Review Focus 2).
- `test_csv_probe_still_works`: istniejący przypadek CSV dla coverage przechodzi (Review Focus 1).
- `test_probe_partitions_are_balanced`: `bench_client --explain-analyze` dla coverage, P=3: w etapie sondującym `partitions=3`, `output_rows` każdego `DataSourceExec` w przedziale ±1 od `total/3` (ścieżka AQE, `ADAPTIVE_QUERY_PLANNER = true`).

- [ ] **Step 6: Uruchom — FAIL**, potem zaimplementuj `RowRangeParquetSource`, `row_range_scan`, kodek; w `coverage_node.rs` sonda (df1) przez `row_range_scan`.

- [ ] **Step 7: Uruchom — PASS** (`uv run pytest tests/test_row_range_split.py -v` + pełny zestaw `-m "not real_data"`). Jeśli `test_probe_partitions_are_balanced` nie da się spełnić pod AQE — STOP, wróć do użytkownika (ryzyko ze speca 9).

- [ ] **Step 8: Commit** — `git commit -m "Split the probe input into equal row ranges carried by the codec"`

---

### Task 2: Opcje zapytania i tryb wyniku A w Balliście (`ResultSinkExec`)

**Files:**
- Create: `src/result_sink.rs`, `src/dist_options.rs`
- Modify: `src/dist_payload.rs` (nowy `DistQuery`, magia `0xD157_0005`), `src/logical_codec.rs`, `src/dist_udtf.rs` (`DistTableFunction::new(op, options)`), `src/dist_provider.rs` (opakowanie planu w sink; schemat `{rows, checksum}` w trybie A), `src/runner.rs` (`connect_with_options`), `src/checksum.rs` (`sum()`, `from_parts`), `src/bin/bench_client.rs` (`--result-mode`), `src/bio_phys_codec.rs` (kodek sinka)
- Test: `src/dist_options.rs`, `src/result_sink.rs` (`#[cfg(test)]`), `tests/test_result_modes.py`

**Interfaces:**
- Produces:
  - `pub enum ResultMode { Full, Count, Checksum }` + `from_cli(&str) -> Option<Self>` (`"full"|"count"|"checksum"`)
  - `pub enum IndexMode { Shared, Local }`, `pub enum OverlapSide { Smaller, Right }`
  - `pub struct DistOptions { pub query_id: u128, pub result_mode: ResultMode, pub index_mode: IndexMode, pub overlap_side: OverlapSide, pub index_dir: PathBuf }`; `DistOptions::from_env() -> Result<Self, String>` (czyta `BIO_INDEX_MODE`, `BIO_OVERLAP_INDEX_SIDE`, `BIO_INDEX_DIR`; brak `BIO_INDEX_DIR` → `<cwd>/.bio_index`; zły wpis = błąd, kod wyjścia 2 w binarkach); `ResultMode`, `IndexMode`, `OverlapSide` też w `src/dist_options.rs`; `with_result_mode(self, ResultMode) -> Self`; `fresh_query_id() -> u128` (czas ns ⊕ pid ⊕ licznik).
  - `pub struct DistQuery { pub payload: DistPayload, pub options: DistOptions }` z `encode()/decode()`; `DistTableFunction::call` nadaje świeży `query_id` przy każdym wywołaniu.
  - `pub struct ResultSinkExec { input, op: DistOp, mode: ResultMode, columns: NormalizedColumns }` — na partycję jeden wiersz `rows: UInt64`, `checksum: UInt64` (null w `Count`); `pub fn normalized_columns(op: DistOp, cols: &Cols) -> NormalizedColumns` (to samo mapowanie co aliasy w `scenario.rs`, z zamianą stron w nearest; zmiana nazw bez kopii danych).
  - `Checksum::sum(&self) -> u64`, `Checksum::from_parts(op, rows: u64, sum: u64) -> Checksum` (sumy częściowe składane `wrapping_add`).
  - `pub async fn connect_with_options(options: DistOptions) -> Result<DFSessionContext>`; `connect_from_env()` = `connect_with_options(DistOptions::from_env()?)`.
  - `bench_client --result-mode full|count|checksum` (domyślnie `full` = dzisiejsze zachowanie); w `count|checksum` nie trzyma paczek, JSON: `checksum` = `null` w `count`.

- [ ] **Step 1: Testy jednostkowe** — `options_from_env_rejects_unknown_values`, `query_encode_decode_round_trip` (wszystkie operacje × tryby), `partial_checksums_add_up` (`Checksum` dwóch połówek paczki, `from_parts` + `wrapping_add` = suma całości), `normalized_columns_match_scenario_aliases` (dla każdej operacji ta sama lista nazw co `scenario.rs`).
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj** typy, kodowanie, `ResultSinkExec` (konsumuje pełne paczki; wiersz emitowany po końcu strumienia wejścia).
- [ ] **Step 4: Uruchom — PASS.**
- [ ] **Step 5: Test integracyjny** `tests/test_result_modes.py::test_count_and_checksum_modes_match_full[op]` dla 5 operacji (obecne plany, `parquet_dirs`, P=4): `rows` z `count` = `rows` z `full`; `checksum` z `checksum` = `checksum` z `full`; w `count` pole `checksum` jest `null`. `test_full_mode_output_unchanged`: `--output` jak dziś.
- [ ] **Step 6: Uruchom — FAIL → implementuj flagę w `bench_client` → PASS** (+ pełny zestaw).
- [ ] **Step 7: Commit** — `git commit -m "Add query options and result mode A with an in-plan result sink"`

---

### Task 3: Tryb A i warianty w harnessie (`B`)

**Files:**
- Modify: `B/bench/runners/polars_bio_runner.py`, `B/bench/runners/common.py` (`--result-mode`), `B/bench/engines.py` (przekazanie trybu do `bench_client`, środowisko wariantów), `B/bench/config.py` (`VARIANTS`, `VARIANT_ENV`), `B/bench/validity.py`, `B/bench/orchestrator.py` (tryb per rodzaj przebiegu)
- Test: `B/tests/bench/test_validity.py` (nowy lub istniejący), `B/tests/bench/test_config.py`, `B/tests/bench/test_orchestrator.py`, `B/tests/test_polars_bio_runner.py`

**Interfaces:**
- Consumes: `bench_client --result-mode` (Task 2).
- Produces:
  - Runnery: `--result-mode full|count|checksum` (polars-bio: `count` sumuje `num_rows` i zwalnia paczkę; `checksum` liczy sumę kontrolną w trakcie; `full` = dziś). Sail: bez zmian (zawsze `full`).
  - `VARIANTS = ("polars_bio", "ballista", "ballista_local", "ballista_right", "sail")`; `VARIANT_ENV = {"ballista": {}, "ballista_local": {"BIO_INDEX_MODE": "local"}, "ballista_right": {"BIO_OVERLAP_INDEX_SIDE": "right"}}` — dołączane do środowiska wszystkich procesów klastra i klienta, zapisywane w `env_record()`.
  - `BallistaEngine` ustawia `BIO_INDEX_DIR = <tymczasowy katalog bloku>/index` (ten sam dla schedulera, executorów i klienta; usuwany razem z katalogiem bloku przy `stop()`).
  - `logscan`: linia logu executora `index_build_ms=<n> index_rows=<n> index_bytes=<n>` (Task 7) → `extra.index_build_s` (maksimum z executorów w danym przebiegu; brak linii → pole pominięte).
  - Orchestrator: przebieg referencyjny i rozgrzewkowy → `checksum`; przebiegi mierzone → `count`; seria może ustawić `result_mode: full` (stare serie bez zmian).
  - `validity.parse_report`: w trybie `count` `checksum` musi być `null`; `invalid_reasons` porównuje `checksum` tylko, gdy raport go ma.

- [ ] **Step 1: Testy** — `test_count_report_without_checksum_is_valid`, `test_count_report_with_wrong_rows_is_invalid`, `test_measured_runs_use_count_and_warmup_uses_checksum` (fake runner rejestruje argumenty), `test_variant_env_reaches_cluster_and_client`, `test_index_dir_is_shared_and_removed_on_stop`, `test_logscan_reads_index_build_time`, `test_polars_bio_runner_count_mode_rows_match_full` (fixture), `test_unknown_variant_rejected`.
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj.**
- [ ] **Step 4: Uruchom — PASS** (`uv run pytest -m "not real_data" -q` w `B`).
- [ ] **Step 5: Commit (w `B`)** — `git commit -m "Measure in result mode A: rows-only measured runs, checksum in warm-up and reference"`

---

### Task 4: Zvendorowane `coitrees` z serializacją i pamięcią pożyczoną

**Files:**
- Create: `vendor/coitrees/` (kopia `coitrees` 0.4.0 z rejestru, z `LICENSE`), sekcja w `vendor/PATCH.md`
- Modify: `Cargo.toml` (`[patch.crates-io] coitrees = { path = "vendor/coitrees" }`), `vendor/coitrees/src/{nosimd,avx,neon}.rs`
- Test: `vendor/coitrees/src/lib.rs` (`#[cfg(test)]`) — uruchamiane z `R` przez `cargo test -p coitrees --lib`

**Interfaces:**
- Produces (dla każdego wariantu, przez alias `COITree<T, I>`):
  - `#[repr(C)]` na `IntervalNode`.
  - `pub fn raw_parts(&self) -> RawParts<'_>` (`nodes: &[u8]`, `root_idx`, `height`, `len`) i `pub unsafe fn from_borrowed(parts: BorrowedParts) -> Self` (węzły w buforze współdzielonym `Arc<dyn AsRef<[u8]> + Send + Sync>`, wyrównanie sprawdzane: błąd, jeśli `ptr % align_of::<IntervalNode<T,I>>() != 0`).
  - `pub const VARIANT: &str` = `"basic"|"avx"|"neon"`, `pub fn node_size::<T, I>() -> usize`.
  - Przechowywanie węzłów: `enum NodeStorage { Owned(Vec<..>), Borrowed { buf, offset, len } }`; zapytania działają na `&[IntervalNode]` z obu.

- [ ] **Step 1: Testy** — `borrowed_tree_answers_like_owned` (losowe 10 000 przedziałów, 1000 zapytań: `query`, `query_count`, `coverage` identyczne), `misaligned_buffer_is_rejected`, `variant_constant_matches_cfg`.
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj** (komentarze `// LOGIC PATCH (ballista-genomics): …` przy każdej zmianie; algorytm budowy i zapytań bez zmian).
- [ ] **Step 4: Uruchom — PASS** + pełny zestaw w `R` (wyniki operacji bez zmian).
- [ ] **Step 5: Commit** — `git commit -m "Vendor coitrees with raw-parts export and borrowed node storage (LOGIC PATCH)"`

---

### Task 5: Łatki logiki w `datafusion-bio-function-ranges`

**Files:**
- Modify: `vendor/datafusion-bio-function-ranges/src/physical_planner/joins/interval_join.rs`, `.../src/nearest_index.rs`, `.../src/interval_tree.rs` (`CountOverlapIndex`), `vendor/PATCH.md` (nowa sekcja na górze), `TECHNICAL.md`, `README.md`
- Test: `src/prebuilt_tests.rs` (`#[cfg(test)]` w naszym crate)

**Interfaces:**
- Produces:
  - `pub struct PrebuiltBuildSide` (opakowanie `JoinLeftData`: `IntervalJoinAlgorithm::Coitrees(AHashMap<u64, COITree<Position,u32>>)` + `RecordBatch`), `pub async fn build_prebuilt_build_side(input: SendableRecordBatchStream, on_left: Vec<PhysicalExprRef>, left_interval: ColInterval, algorithm: Algorithm) -> Result<PrebuiltBuildSide>` (ta sama logika co `collect_left_input`, wydzielona, nie skopiowana), `PrebuiltBuildSide::from_parts(keys: Vec<u64>, trees: Vec<COITree<Position,u32>>, batch: RecordBatch) -> Self`, `parts(&self)` do serializacji.
  - `IntervalJoinExec::try_new_with_build_side(left_schema_plan, right, on, filter, intervals, join_type, projection, null_equals_null, algorithm, low_memory, build: Arc<PrebuiltBuildSide>) -> Result<Self>` — w `execute()` tryb `CollectLeft` używa `build` zamiast `collect_left_input`; lewe dziecko nie jest wykonywane.
  - `NearestIntervalIndex::from_parts(tree, by_start, prefix_max_end, by_end)` / `parts(&self)` z przechowywaniem `Owned|Borrowed` (`by_end` zapisywany i ładowany, nie liczony leniwie po załadowaniu); `CountOverlapIndex::from_parts(starts, ends)` / `parts()` analogicznie.

- [ ] **Step 1: Testy** — `join_with_prebuilt_side_equals_collect_left` (fixture A/B, P=3: multizbiór wierszy identyczny), `nearest_index_round_trip_answers_like_built` (k=1, include_overlaps, odległości), `count_index_round_trip_answers_like_built`.
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj** (komentarze `LOGIC PATCH`; sekcja `## LOGIC PATCHES (not visibility-only)` w `PATCH.md`: co, gdzie, dlaczego nie dało się inaczej, który test dowodzi braku zmiany algorytmu; odwołania w `TECHNICAL.md` i `README.md`).
- [ ] **Step 4: Uruchom — PASS** + pełny zestaw.
- [ ] **Step 5: Commit** — `git commit -m "LOGIC PATCH: accept a prebuilt build side in IntervalJoinExec; borrowed nearest/count index storage"`

---

### Task 6: Plik indeksu, plik-blokada, rejestr procesu

**Files:**
- Create: `src/index_file.rs`, `src/index_lock.rs`, `src/index_registry.rs`
- Modify: `src/lib.rs`, `Cargo.toml` (`memmap2`, wersja z `Cargo.lock` jeśli już jest)
- Test: w modułach (`#[cfg(test)]`)

**Interfaces:**
- Consumes: Task 4 (`raw_parts`, `from_borrowed`, `VARIANT`), Task 5 (`PrebuiltBuildSide`, `from_parts`).
- Produces:
  - `pub enum IndexKind { Overlap, Nearest, Coverage, Count, Subtract }`
  - `pub struct SubtractIndex { pub trees: AHashMap<String, COITree<(), u32>>, pub empty: AHashMap<String, Vec<i32>> }` (puste przedziały df2 osobno — COITree ich nie zwraca)
  - `pub enum IndexData { Overlap(Arc<PrebuiltBuildSide>), Nearest { batch: RecordBatch, indexes: Arc<AHashMap<String, NearestIntervalIndex>> }, Coverage(Arc<AHashMap<String, COITree<(), u32>>>), Count(Arc<AHashMap<String, CountOverlapIndex>>), Subtract(Arc<SubtractIndex>) }`
  - `pub fn write_index_file(path: &Path, data: &IndexData) -> Result<u64>` (zapis do `*.tmp` + `rename`); `pub fn open_index_file(path: &Path, kind: IndexKind) -> Result<IndexData>` (`mmap` + `FileDecoder` z `require_alignment = true`; nagłówek: magia `BGIDX001`, wersja `1`, `kind`, `coitrees::VARIANT`, rozmiar węzła; niezgodność = `DataFusionError::Execution` z nazwą pola).
  - `pub const DEFAULT_INDEX_WAIT: Duration = Duration::from_secs(600);`
  - `pub enum BuildOutcome { Built, Loaded }`
  - `pub async fn build_or_wait<F, Fut>(dir: &Path, build: F, timeout: Duration) -> Result<(PathBuf, BuildOutcome)> where F: FnOnce(PathBuf) -> Fut, Fut: Future<Output = Result<()>>` — pliki `index.lock` (`create_new`), `index.arrow`, `index.error`.
  - `pub struct IndexKey { pub query_id: u128, pub kind: IndexKind }`; `pub async fn registry_get_or_init<F, Fut>(key: IndexKey, index_dir: &Path, init: F) -> Result<(Arc<IndexData>, bool /*initialized here*/)>` — globalny rejestr procesu; nowy `query_id` usuwa wpisy starszych i kasuje ich katalogi `index_dir/<stary query_id>` (`remove_dir_all`, `NotFound` ignorowane — mapowane pliki zostają ważne po usunięciu).

- [ ] **Step 1: Testy** — `round_trip_each_kind` (5 rodzajów, zapytania po załadowaniu = przed zapisem), `rejects_wrong_magic_version_kind_variant`, `load_does_not_copy` (wskaźniki buforów wewnątrz zakresu `mmap`), `one_builder_among_concurrent_tasks` (16 zadań tokio na jednym katalogu: dokładnie jedno `Built`), `builder_error_propagates_to_waiters`, `stale_lock_times_out` (ręcznie utworzony `index.lock` bez pliku → błąd po limicie 200 ms, Review Focus 3), `registry_evicts_previous_query`, `registry_eviction_removes_index_dir`.
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj.**
- [ ] **Step 4: Uruchom — PASS.**
- [ ] **Step 5: Commit** — `git commit -m "Add the index file format, the build-once lock protocol and the per-process index registry"`

---

### Task 7: `IndexedProbeExec` i overlap na nowej ścieżce

**Files:**
- Create: `src/indexed_probe.rs`
- Modify: `src/dist_provider.rs` (nowy plan overlap; usunąć `collect_left_at_planning`), `src/bio_phys_codec.rs` (kodek węzła), `src/physical_codec.rs` (ścieżka `IntervalJoinExec` z planu znika — zostawić tylko, jeśli coś jej jeszcze używa), `TECHNICAL.md`
- Test: `tests/test_index_once.py`, `tests/test_ballista_distribution_evidence.py` (asercje overlap)

**Interfaces:**
- Consumes: Task 1 (`row_range_scan`), Task 2 (`DistOptions`, `ResultSinkExec`), Task 5, Task 6.
- Produces:
  - `pub enum IndexSource { Shared { dir: PathBuf }, Local }` (z `DistOptions`; katalog = `index_dir/<query_id>/<kind>`)
  - `pub enum ProbeOp { Overlap { swapped: bool, strict: bool }, Nearest { k: u32, include_overlaps: bool, compute_distance: bool, strict: bool }, Coverage { coverage: bool, strict: bool }, Subtract { strict: bool } }`
  - `pub struct IndexedProbeExec { op: ProbeOp, source: IndexSource, query_id: u128, indexed: TableRef, indexed_cols: Cols, probe: Arc<dyn ExecutionPlan>, probe_cols: Cols, schema: SchemaRef }` — `execute(p)`: indeks z `registry_get_or_init` (shared: `build_or_wait` + `open_index_file`; local: budowa w pamięci), potem kernel; metryki `index_builds`, `index_loads`, `index_rows`, `index_build_time`; zadanie, które zbudowało indeks, loguje na `info` linię `index_build_ms=<n> index_rows=<n> index_bytes=<n>` (czyta ją `logscan` w `B`, Task 3).
  - Overlap: strona indeksu = mniejsza (suma `read_file_rows`; remis → df2) albo df2 (`OverlapSide::Right`); schemat wyniku jak dziś (`left_*` = df1, `right_*` = df2), przy zamianie przestawienie kolumn bez kopii.

- [ ] **Step 1: Testy** w `tests/test_index_once.py`:
  - `test_overlap_matches_polars_bio[mode][side][P]` — `BIO_INDEX_MODE ∈ {shared, local}`, `BIO_OVERLAP_INDEX_SIDE ∈ {smaller, right}`, P ∈ {2, 3, 4}; fixture z df1 mniejszym i (osobny parametr) df2 mniejszym.
  - `test_overlap_empty_indexed_side` i `test_contig_only_on_probe_side` (Review Focus 4).
  - `test_two_queries_in_one_cluster_do_not_share_index` (klaster wieloprocesowy, overlap A×B potem B×A: oba poprawne; RSS executorów po 2. ≤ po 1. + 10%) (Review Focus 5).
  W `test_ballista_distribution_evidence.py`: `test_overlap_single_stage_one_build` (shared: jeden `SuccessfulStage` poza etapem sinka, suma `index_builds` = 1, `index_rows` = min(|df1|,|df2|)), `test_overlap_local_builds_per_executor` (klaster 2 procesy: suma `index_builds` = 2; pominięty przy < 2 wolnych CPU), `test_no_shuffle_of_input_data` (brak `ShuffleWriterExec` nad skanem wejścia), `test_task_plan_is_small` (< 64 KiB na zadanie).
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj** `IndexedProbeExec` (wspólny dla 4 operacji, w tym zadaniu tylko gałąź overlap) i plan overlap w `DistBioProvider::scan`.
- [ ] **Step 4: Uruchom — PASS** + pełny zestaw.
- [ ] **Step 5: Commit** — `git commit -m "Run overlap in one stage with an index built once and an equally split probe"`

---

### Task 8: nearest i coverage na nowej ścieżce; usunięcie broadcastu w planie

**Files:**
- Modify: `src/indexed_probe.rs` (gałęzie Nearest, Coverage/Count), `src/dist_provider.rs`, `src/bio_phys_codec.rs` (usunąć kodowanie `NearestExec`/`DistCoverageExec`), `src/coverage_node.rs` (usunąć starą ścieżkę; zostaje tylko to, czego używa nowa), `src/lib.rs`
- Delete: `src/broadcast.rs`, funkcje danych w `src/codec_io.rs` (`write_batch_ipc`, `read_batch_ipc`, `ipc_len`)
- Modify (`B`): `B/tests/test_ballista_grpc_limit.py`, `B/tests/test_ballista_broadcast_bytes.py` — usunąć (testują usuniętą ścieżkę) albo zastąpić testem „plan zadania < 64 KiB”
- Test: `tests/test_index_once.py`, `tests/test_ballista_distribution_evidence.py`

**Interfaces:**
- Consumes: Task 7 (`IndexedProbeExec`, `ProbeOp`).
- Produces: nearest — indeks df2 + dane df2 z `IndexData::Nearest`, kernel `get_nearest_stream`; coverage — `IndexData::Coverage`/`Count`, kernel `get_stream`/`get_count_stream`; konwencja stron i `strict` jak w `scenario.rs`.

- [ ] **Step 1: Testy** — `test_nearest_matches_polars_bio[mode][P]`, `test_coverage_matches_polars_bio[mode][P]`, `test_nearest_and_coverage_empty_indexed_side`; evidence: `test_nearest_coverage_single_stage_one_build`, `test_task_plan_is_small` (< 64 KiB na zadanie także przy df2 = 9,9 mln wierszy w teście `real_data`), `test_no_broadcast_symbols_left` (`grep` po `src/`: brak `check_broadcast_fits`, `write_batch_ipc`, `DistCoverageExec`).
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj; usuń martwy kod; zaktualizuj testy w `B`.**
- [ ] **Step 4: Uruchom — PASS** (`R` i `B`).
- [ ] **Step 5: Commit** (w `R` i osobno w `B`) — `git commit -m "Move nearest and coverage to the indexed probe; drop the in-plan broadcast"`

---

### Task 9: Strumieniowy subtract

**Files:**
- Create: `src/streaming_subtract.rs`
- Modify: `src/indexed_probe.rs` (gałąź Subtract), `src/dist_provider.rs`, `src/bio_phys_codec.rs` (usunąć `SubtractExec`)
- Test: `src/streaming_subtract.rs` (`#[cfg(test)]`), `tests/test_index_once.py`

**Interfaces:**
- Consumes: Task 6 (`SubtractIndex`), Task 7.
- Produces: `pub fn subtract_stream(probe: SendableRecordBatchStream, index: Arc<SubtractIndex>, cols: Cols, strict: bool, schema: SchemaRef) -> SendableRecordBatchStream` — dla każdego przedziału df1: trafienia z drzewa (zawężenie jak `interval_tree.rs:227-230`), puste przedziały z `index.empty` (wyszukiwanie binarne), sortowanie po początku, cięcie tą samą arytmetyką co `subtract.rs:400-450` (`strict`/`weak`); dodatkowe kolumny df1 przez `take`; współrzędne spoza `i32` → `DataFusionError::Execution("subtract: coordinate … outside i32")`.

- [ ] **Step 1: Testy jednostkowe** (wartości z polars-bio liczone raz w teście Pythona i wpisane jako stałe): `touching_intervals_strict_vs_weak`, `empty_df2_interval_splits_df1`, `overlapping_df2_intervals`, `empty_df2`, `contig_only_in_df1`, `extra_columns_follow_df1_row`, `coordinate_outside_i32_is_an_error`.
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj.**
- [ ] **Step 4: Uruchom — PASS.**
- [ ] **Step 5: Integracja** — `test_subtract_matches_polars_bio[mode][P]` + istniejące `test_coverage_subtract_correctness.py`; evidence `test_subtract_no_contig_repartition`.
- [ ] **Step 6: Uruchom — PASS** + pełny zestaw.
- [ ] **Step 7: Commit** — `git commit -m "Replace the contig-partitioned subtract with a streaming subtract over the df2 index"`

---

### Task 10: Merge w dwóch fazach

**Files:**
- Create: `src/two_phase_merge.rs`
- Modify: `src/dist_provider.rs`, `src/dist_udtf.rs` (`min_dist < 0` → błąd planowania), `src/bio_phys_codec.rs` (kodek nowych węzłów; `MergeExec` znika z planu), `src/cluster.rs` (jawne wyłączenie scalania partycji AQE)
- Test: `src/two_phase_merge.rs` (`#[cfg(test)]`), `tests/test_merge_correctness.py`, `tests/test_ballista_distribution_evidence.py`

**Interfaces:**
- Consumes: Task 1, Task 2.
- Produces:
  - `pub struct PartialMergeExec { input: Arc<dyn ExecutionPlan>, columns: Cols, min_dist: i64, strict: bool }` — `execute(p)` tworzy `MergeExec { input: …, .. }` wewnątrz i wykonuje partycję `p`; deklaruje uporządkowanie wyjścia (chromosom rosnąco, start rosnąco).
  - `pub struct FinalMergeExec { input, columns, min_dist, strict }` — jedna partycja, wymaga `SinglePartition` i tego uporządkowania; jeden przebieg: skleja kolejne przedziały tego samego chromosomu tym samym warunkiem co kernel `merge.rs`, `n_intervals` sumuje.
  - Plan: `ResultSink(FinalMerge(SortPreservingMergeExec(PartialMerge(row_range_scan))))` (tryb `full`: bez sinka).

- [ ] **Step 1: Testy** — jednostkowe `final_merge_glues_seams_and_sums_counts` (dwa posortowane strumienie z przedziałem przeciętym granicą), `final_merge_respects_strict_and_min_dist`, `negative_min_dist_rejected`; Python `test_merge_matches_polars_bio[P]` P ∈ {2, 3, 4}; evidence `test_merge_two_stages_no_contig_hash` (dokładnie 2 etapy, brak `Hash([chrom`).
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Zaimplementuj.**
- [ ] **Step 4: Uruchom — PASS** + pełny zestaw.
- [ ] **Step 5: Commit** — `git commit -m "Merge in two phases: parallel sort-and-merge of equal parts, then one streaming pass"`

---

### Task 11: Audyt kopii i dokumentacja

**Files:**
- Modify: `TECHNICAL.md` (sekcja „Copy audit”: tabela przejść — hop, plik:linia, kopia tak/nie, dlaczego; sekcja „Index once” z protokołem blokady i ograniczeniem jednego hosta; tryby i zmienne), `README.md` (nowy kształt planu, odnośnik do LOGIC PATCHES), `vendor/PATCH.md` (spójność), `src/cluster.rs` (`ballista.shuffle.compression.codec = "none"`)
- Test: `tests/test_ballista_distribution_evidence.py` (`test_technical_doc_lists_copy_audit` — obecność tabeli i każdego węzła z `src/`), `tests/test_no_workshop_refs.py` (bez zmian, ma przechodzić)

- [ ] **Step 1: Test** — `test_technical_doc_lists_copy_audit`, `test_shuffle_codec_is_none` (`bench_client --version-info` zwraca `shuffle_compression_codec: "none"`).
- [ ] **Step 2: Uruchom — FAIL.**
- [ ] **Step 3: Przejdź każdą ścieżkę danych w nowym kodzie i wypełnij tabelę** (obowiązkowo bez kopii: sonda → kernel, ładowanie pliku indeksu, wynik → sink; opisane kopie: budowa indeksu, sortowanie fazy 1 merge, kolumny wyniku, kopia start/end w `get_nearest_stream`, jeśli łatka jej nie usunęła); ustaw kodek; dopisz `shuffle_compression_codec` do `--version-info`.
- [ ] **Step 4: Uruchom — PASS** + pełny zestaw; `cargo clippy --all-targets -- -D warnings` bez nowych ostrzeżeń.
- [ ] **Step 5: Commit** — `git commit -m "Document the copy audit and the index-once design; disable shuffle compression"`

---

### Task 12: Seria pomiarowa (`B`)

**Files:**
- Create: `B/bench/conf/index_once.yaml`
- Modify: `B/engines/ballista-genomics` (submoduł → commit z Task 11), `B/README.md` (opis serii)
- Test: `B/tests/bench/test_config.py` (`test_index_once_config_loads`)

**Interfaces:**
- Consumes: Task 3 (warianty, tryb A), Tasks 7–11.
- Produces: konfiguracja serii — scenariusze z `conf/blog/benchmark_single_thread-4tools-benchmark-2026.yaml`: overlap/nearest/coverage × {1-2, 2-1, 3-7, 7-3, 7-8, 8-7}, subtract × te same + 5-1, merge × {5, 1, 2, 3, 7, 8}; `variants: [polars_bio, ballista, ballista_local, ballista_right]`; `parallelism: [1, 2, 4, 8]`; `result_mode` domyślny (A); jawne `expected_invalid`/wykluczenia dla scenariuszy, które nie mieszczą się w 5 GB (ustalone w Step 3).

- [ ] **Step 1: Test** `test_index_once_config_loads` (31 scenariuszy, 4 warianty, `ballista_right` uruchamiany tylko dla overlap — reszta scenariuszy w tym wariancie pominięta z podanym powodem).
- [ ] **Step 2: Uruchom — FAIL → dodaj konfigurację (i ewentualne filtrowanie scenariuszy per wariant w `config.py`) → PASS.**
- [ ] **Step 3: Próba pamięci** — dla 7-8, 8-7, 5-1, merge 5 przy P=8: pojedynczy przebieg każdego wariantu z obserwacją swapu; scenariusze ze swapem → wykluczenie w YAML z powodem. (Orientacyjne, bez checklisty RAM.)
- [ ] **Step 4: Podbij submoduł, commit (w `B`)** — `git commit -m "Add the index-once measurement series"`
- [ ] **Step 5: Seria do pracy — uruchamia użytkownik** z Windows Terminal po checkliście RAM: `uv run python -m bench.orchestrator bench/conf/index_once.yaml`, potem `uv run python -m bench.report bench/results/index_once/<czas>`. Przed startem przypomnieć checklistę (zamknąć VS Code i aplikacje w tle, `.wslconfig` 5 GB, przebieg ze swapem nieważny).
