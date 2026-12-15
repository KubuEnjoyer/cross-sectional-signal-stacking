# Specifica Tecnica: `src/data_loader.py` (Modulo A)

## 1. Obiettivo e Responsabilità
Il modulo `src/data_loader.py` gestisce la pipeline **ETL (Extract, Transform, Load)** per l'acquisizione, la pulizia e l'allineamento temporale dei dati di mercato giornalieri. 

Il suo scopo è produrre un unico dataset deterministico, serializzato in formato binario **Apache Parquet**, strutturato come `pandas.DataFrame` con **`MultiIndex (Date, Ticker)`** e privo di *look-ahead bias*.

---

## 2. Architettura delle Funzioni
Il modulo deve essere strutturato in **4 funzioni modulari** (3 funzioni pure/atomiche + 1 orchestratore) per garantire separazione tra I/O di rete e logica di trasformazione, rendendo il codice testabile via `pytest` senza dipendere dalla connessione internet.

### 2.1 `download_raw_ohlcv` (Extract)
* **Scopo:** Scaricare i prezzi rettificati e i volumi storici da Yahoo Finance e ruotare il DataFrame dalla forma "larga" a quella "verticale".
* **Firma:**
  ```python
  def download_raw_ohlcv(
      tickers: list[str],
      start_date: str,
      end_date: str,
      interval: str = "1d",
  ) -> pd.DataFrame:
  ```
* **Requisiti Implementativi:**
  1. Se `end_date` è la stringa `"today"` (case-insensitive), convertirla dinamicamente nella data corrente in formato ISO `"YYYY-MM-DD"`.
  2. Chiamare `yf.download(...)` impostando obbligatoriamente:
     * `auto_adjust=True` (rettifica retroattivamente Open, High, Low, Close e Volume per split e dividendi).
     * `group_by="ticker"` (organizza le colonne su due livelli: `(Ticker, Metric)`).
     * `threads=True` e `progress=False`.
  3. Eseguire il reshape delle colonne tramite `.stack(level=0)` per spostare il livello `Ticker` sulle righe, assegnare i nomi `["Date", "Ticker"]` al `MultiIndex`, ordinare l'indice con `.sort_index()` e selezionare esclusivamente le 5 colonne: `["Open", "High", "Low", "Close", "Volume"]`.
* **Output Atteso:** `pd.DataFrame` con `MultiIndex (Date, Ticker)` e 5 colonne `float64`.

---

### 2.2 `clean_market_data` (Transform — Qualità & Missing Values)
* **Scopo:** Filtrare i titoli con storico insufficiente e colmare brevi interruzioni tecniche senza introdurre contaminazione dal futuro.
* **Firma:**
  ```python
  def clean_market_data(
      df_raw: pd.DataFrame,
      max_missing_pct: float = 0.10,
      ffill_limit: int = 2,
  ) -> pd.DataFrame:
  ```
* **Requisiti Implementativi:**
  1. **Filtro Qualità per Ticker:** Calcolare per ciascun titolo (`.groupby(level="Ticker")`) la frazione di osservazioni `NaN` sulla colonna `Close`. Scartare dall'universo tutti i ticker che superano `max_missing_pct` (es. titoli quotati troppo recentemente rispetto a `start_date`).
  2. **Forward-Fill Limitato:** Applicare `.groupby(level="Ticker")[cols].ffill(limit=ffill_limit)` su tutte e 5 le colonne OHLCV.
     * *Vincolo critico:* È vietato usare `.bfill()` o `.interpolate()`, poiché utilizzerebbero prezzi futuri per riempire buchi passati (*look-ahead bias*).
     * *Vincolo critico:* Il limite `ffill_limit=2` impedisce di congelare il prezzo di un titolo fermo per settimane (che genererebbe una volatilità artificiale pari a zero).

---

### 2.3 `compute_forward_returns` (Transform — Target Variable)
* **Scopo:** Calcolare il rendimento futuro a $h$ giorni $r_{i, t+h}$ e allinearlo rigorosamente alla riga della data $t$.
* **Firma:**
  ```python
  def compute_forward_returns(
      df: pd.DataFrame,
      horizon: int = 1,
  ) -> pd.DataFrame:
  ```
* **Formula Matematica:**
  $$r_{i, t+h} = \frac{P_{i, t+h}}{P_{i, t}} - 1$$
* **Requisiti Implementativi:**
  1. Calcolare la variazione percentuale raggruppata per singolo ticker e shiftarla indietro di $h$ periodi:
     ```python
     out["forward_return"] = (
         out.groupby(level="Ticker")["Close"]
         .pct_change(horizon, fill_method=None)
         .shift(-horizon)
     )
     ```
  2. Rimuovere le righe in cui `Close` o `forward_return` sono `NaN` (incluse le ultime $h$ giornate dell'intero dataset per ciascun titolo).

---

### 2.4 `load_or_fetch_market_data` (Orchestratore & Cache Parquet)
* **Scopo:** Punto di ingresso unico esposto ai notebook e agli script di pipeline. Gestisce la persistenza su disco in formato Parquet per garantire velocità e riproducibilità.
* **Firma:**
  ```python
  def load_or_fetch_market_data(
      data_cfg: dict,
      raw_path: str | Path = "data/raw/prices_raw.parquet",
      processed_path: str | Path = "data/processed/market_data.parquet",
      force_download: bool = False,
  ) -> pd.DataFrame:
  ```
* **Logica di Esecuzione (Idempotente):**
  1. Se `processed_path` esiste su disco e `force_download=False`, caricare e restituire immediatamente `pd.read_parquet(processed_path)`.
  2. Altrimenti, creare le directory genitori se assenti (`mkdir(parents=True, exist_ok=True)`).
  3. Se `raw_path` esiste e `force_download=False`, leggere `df_raw` dalla cache locale; altrimenti invocare `download_raw_ohlcv` e salvare `prices_raw.parquet` con `engine="pyarrow"` e `compression="snappy"`.
  4. Eseguire in cascata `clean_market_data` $\rightarrow$ `compute_forward_returns`.
  5. Serializzare il risultato finale in `processed_path` (`market_data.parquet`) e restituire il `DataFrame`.

---

## 3. Schema del Dataset Finale (`market_data.parquet`)

| Livello / Colonna | Tipo | Descrizione |
| :--- | :--- | :--- |
| **`Date`** *(Index 0)* | `datetime64[ns]` | Data di chiusura della seduta borsistica (ordinata crescente). |
| **`Ticker`** *(Index 1)* | `object` / `string` | Simbolo azionario univoco (ordinato alfabeticamente). |
| **`Open`** | `float64` | Prezzo di apertura rettificato per split e dividendi. |
| **`High`** | `float64` | Prezzo massimo giornaliero rettificato. |
| **`Low`** | `float64` | Prezzo minimo giornaliero rettificato. |
| **`Close`** | `float64` | Prezzo di chiusura rettificato (usato per segnali e target). |
| **`Volume`** | `float64` | Volume giornaliero rettificato per gli split. |
| **`forward_return`** | `float64` | Rendimento realizzato tra $t$ e $t+h$, allineato alla data $t$. |

---

## 4. Criteri di Accettazione (Checklist di Verifica)
Prima di passare al Modulo B (`src/signals.py`), verificare che:
- [ ] `df.index.names == ["Date", "Ticker"]` e `df.index.is_monotonic_increasing` sia `True`.
- [ ] Non esistano `NaN` nelle colonne `Close` e `forward_return`.
- [ ] I titoli con >10% di dati mancanti (es. `PLTR` su storico dal 2015) siano stati correttamente esclusi.
- [ ] Un test unitario confermi che modificare il prezzo `Close` al tempo $t+2$ non alteri né i prezzi puliti né i segnali al tempo $t$ (solo `forward_return` a $t+1$ cambia).