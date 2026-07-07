# plapMM

`plapMM` (𝙥arallel [𝙡𝙖𝙥ply](https://rdrr.io/r/base/lapply.html) using [**𝙢**irai](https://CRAN.R-project.org/package=mirai) and [𝙢ori](https://CRAN.R-project.org/package=mori)) is a small R package with two exported functions:

```r
plapply(X, FUN, ...)
plapplyLB(X, FUN, ...)
```

They are intended as **drop-in replacements for `base::lapply()`**: no cluster
object, export list, package list, or setup call is required on the user side.
Both functions return a list in the same order as `base::lapply()` and preserve
names.

## Design

- `plapply()` uses a non-dispatcher `mirai` daemon profile and static chunks.
- `plapplyLB()` uses a dispatcher-backed `mirai` daemon profile and more chunks
  for load-balanced scheduling.
- Detected globals and large supported `X` objects are passed through
  `mori::share()` when they meet the sharing threshold. Shared wrappers are
  cached by object identity to avoid re-sharing unchanged large objects across
  repeated calls.
- Attached packages from the caller session are loaded on workers in the caller
  search-path order, and loaded namespaces are synchronized by default.
- The caller session's `.libPaths()`, serializable/settable `options()`,
  environment variables, and working directory are synchronized before jobs run.
  Options and environment variables are applied one-by-one so one problematic
  setting does not prevent the rest from being mirrored.
- For load-balanced runs with many chunks, the function, captured globals, and
  dots are exported once per daemon profile and reused by small chunk jobs.

`mirai` daemons are separate local R processes, not same-heap R threads.
`mori` supplies the shared-memory layer for supported R objects, so workers can
map shared objects instead of receiving a full serialized copy.

## Installation

```r
install.packages("plapMM_0.3.2.tar.gz", repos = NULL, type = "source")
```

On Windows this is intended to build with Rtools like any ordinary source
package.

## Usage

```r
library(plapMM)

plapply(1:4, sqrt)
plapplyLB(1:4, function(x, shift) x + shift, shift = 10)
```

No user-side package export step is needed for attached packages:

```r
library(splines)
plapply(1:3, function(i) ncol(ns(seq_len(20) + i, df = 4)))
```

## Tuning without changing the function interface

The function signatures remain exactly `X, FUN, ...`. Runtime behavior can be
controlled through options or environment variables:

```r
options(plapMM.workers = 4)
options(plapMM.share_min_bytes = 33554432)
options(plapMM.lb_chunks_per_worker = 4)
options(plapMM.cache_shared = TRUE)
options(plapMM.cache_max_entries = 64)
options(plapMM.sync_loaded_namespaces = TRUE)
options(plapMM.sync_options = TRUE)
options(plapMM.sync_envvars = TRUE)
options(plapMM.strict_option_sync = FALSE)
options(plapMM.strict_envvar_sync = FALSE)
```

Environment variable fallbacks include `PLAPMM_WORKERS`,
`PLAPMM_SHARE_MIN_BYTES`, `PLAPMM_SYNC_LOADED_NAMESPACES`,
`PLAPMM_SYNC_OPTIONS`, `PLAPMM_SYNC_ENVVARS`, and, for compatibility with the
earlier prototype, corresponding `PLAP_*` names. Earlier `plap.*` option names
are also accepted as fallbacks. By default, option or environment-variable
settings that cannot be applied on a worker are skipped; set the strict sync
options to `TRUE` to turn such cases into errors.

## Benchmarks

After installation:

```r
source(system.file("bench", "benchmark-plapMM.R", package = "plapMM"))
```

A compatibility filename is also installed:

```r
source(system.file("bench", "benchmark-plap.R", package = "plapMM"))
```

Useful benchmark environment variables:

```sh
PLAPMM_BENCH_WORKERS=4 \
PLAPMM_BENCH_BIG_N=8000000 \
PLAPMM_BENCH_TASKS=96 \
Rscript -e "source(system.file('bench', 'benchmark-plapMM.R', package = 'plapMM'))"
```

## Limitations

Automatic global discovery is necessarily best effort. Code using dynamic lookup
such as `get()`, `eval(parse())`, or heavy non-standard evaluation can hide
required objects from static analysis. In such cases, ordinary namespaced calls
like `pkg::fun()` remain the most reliable pattern. Side effects performed
inside workers, such as changing an option or environment variable inside `FUN`,
do not propagate back to the caller because `mirai` workers are separate R
processes.
