# Benchmark plapMM against base::lapply().
# Run after installing plapMM:
# source(system.file("bench", "benchmark-plapMM.R", package = "plapMM"))

library(plapMM)

num_env <- function(name, default) {
  value <- Sys.getenv(name, "")
  if (!nzchar(value)) {
    return(default)
  }
  out <- suppressWarnings(as.numeric(value))
  if (is.na(out) || out <= 0) default else out
}

int_env <- function(name, default) as.integer(num_env(name, default))

bench_detect_cores <- function() {
  env_n <- suppressWarnings(as.integer(Sys.getenv("NUMBER_OF_PROCESSORS", "")))
  if (!is.na(env_n) && env_n > 0L) return(env_n)

  if (file.exists("/proc/cpuinfo")) {
    cpuinfo <- tryCatch(readLines("/proc/cpuinfo", warn = FALSE), error = function(e) character())
    n <- sum(grepl("^processor\\s*:", cpuinfo))
    if (!is.na(n) && n > 0L) return(as.integer(n))
  }

  n <- tryCatch(
    suppressWarnings(as.integer(system2("getconf", "_NPROCESSORS_ONLN", stdout = TRUE, stderr = FALSE)[1L])),
    error = function(e) NA_integer_
  )
  if (!is.na(n) && n > 0L) return(n)

  n <- tryCatch(
    suppressWarnings(as.integer(system2("sysctl", c("-n", "hw.ncpu"), stdout = TRUE, stderr = FALSE)[1L])),
    error = function(e) NA_integer_
  )
  if (!is.na(n) && n > 0L) return(n)

  2L
}

cores <- bench_detect_cores()
if (is.na(cores) || cores < 2L) cores <- 2L
workers <- int_env("PLAPMM_BENCH_WORKERS", max(2L, min(4L, cores - 1L)))
big_n <- int_env("PLAPMM_BENCH_BIG_N", 8000000L)
tasks_n <- int_env("PLAPMM_BENCH_TASKS", 96L)
window_n <- int_env("PLAPMM_BENCH_WINDOW", 250000L)
reps_n <- int_env("PLAPMM_BENCH_REPS", 5L)
list_items <- int_env("PLAPMM_BENCH_LIST_ITEMS", 64L)
list_len <- int_env("PLAPMM_BENCH_LIST_LEN", 200000L)
list_reps <- int_env("PLAPMM_BENCH_LIST_REPS", 2L)
share_min <- num_env("PLAPMM_BENCH_SHARE_MIN_BYTES", 33554432)

if (big_n <= window_n + 100L) {
  big_n <- window_n + 1000L
}

old_options <- options(
  plapMM.workers = workers,
  plapMM.share_min_bytes = share_min,
  plapMM.lb_chunks_per_worker = 4L
)
on.exit(options(old_options), add = TRUE)
on.exit(plapMM:::plapMM_shutdown(), add = TRUE)

cat("plapMM benchmark\n")
cat("workers:", workers, "\n")
cat("large global length:", big_n, "\n")
cat("large global window:", window_n, "\n")
cat("large global task repetitions:", reps_n, "\n")
cat("tasks:", tasks_n, "\n")
cat("large X list:", list_items, "items x", list_len, "length\n")
cat("large X repetitions:", list_reps, "\n")
cat("share threshold bytes:", share_min, "\n\n")

results <- list()

bench <- function(label, expr) {
  gc()
  elapsed <- system.time(value <- force(expr))[["elapsed"]]
  results[[length(results) + 1L]] <<- data.frame(
    label = label,
    elapsed_seconds = unname(elapsed),
    stringsAsFactors = FALSE
  )
  value
}

check_same <- function(a, b, label) {
  ok <- isTRUE(all.equal(a, b, tolerance = 1e-10, check.attributes = TRUE))
  if (!ok) {
    stop("results differ for ", label, call. = FALSE)
  }
}

named_list <- function(value, nm) {
  out <- list(value)
  names(out) <- nm
  out
}

attached_pkgs <- function() {
  out <- search()[startsWith(search(), "package:")]
  out <- sub("^package:", "", out)
  out[out != "base"]
}

cat("Consistency checks: package order, package symbols, options, env vars
")
caller_attached <- attached_pkgs()
worker_attached <- plapply(1L, function(i) {
  out <- search()[startsWith(search(), "package:")]
  out <- sub("^package:", "", out)
  out[out != "base"]
})[[1L]]
check_same(worker_attached, caller_attached, "attached package order plapply")
worker_attached <- plapplyLB(1L, function(i) {
  out <- search()[startsWith(search(), "package:")]
  out <- sub("^package:", "", out)
  out[out != "base"]
})[[1L]]
check_same(worker_attached, caller_attached, "attached package order plapplyLB")

if (requireNamespace("splines", quietly = TRUE)) {
  suppressPackageStartupMessages(library(splines))
  expected_pkg <- lapply(1:3, function(i) ncol(ns(seq_len(30) + i, df = 5)))
  check_same(plapply(1:3, function(i) ncol(ns(seq_len(30) + i, df = 5))),
             expected_pkg, "unqualified splines::ns plapply")
  check_same(plapplyLB(1:3, function(i) ncol(ns(seq_len(30) + i, df = 5))),
             expected_pkg, "unqualified splines::ns plapplyLB")
}

if (requireNamespace("tools", quietly = TRUE)) {
  suppressPackageStartupMessages(library(tools))
  files <- c("a.csv", "b.txt", "c.rds")
  expected_pkg <- lapply(seq_along(files), function(i) file_ext(files[[i]]))
  check_same(plapply(seq_along(files), function(i) file_ext(files[[i]])),
             expected_pkg, "unqualified tools::file_ext plapply")
  check_same(plapplyLB(seq_along(files), function(i) file_ext(files[[i]])),
             expected_pkg, "unqualified tools::file_ext plapplyLB")
}

opt_name <- paste0("plapMM.bench.option.", Sys.getpid())
env_name <- paste0("PLAPMM_BENCH_ENV_", Sys.getpid())
old_opt_value <- options()[[opt_name]]
old_env_value <- Sys.getenv(env_name, unset = NA_character_)
on.exit(do.call(options, named_list(old_opt_value, opt_name)), add = TRUE)
on.exit({
  if (is.na(old_env_value)) {
    Sys.unsetenv(env_name)
  } else {
    do.call(Sys.setenv, named_list(old_env_value, env_name))
  }
}, add = TRUE)

state_fun <- function(i, opt_name, env_name) {
  list(
    option = getOption(opt_name, default = NA_character_),
    env = Sys.getenv(env_name, unset = NA_character_)
  )
}
do.call(options, named_list("alpha", opt_name))
do.call(Sys.setenv, named_list("alpha", env_name))
expected_state <- lapply(1:2, state_fun, opt_name = opt_name, env_name = env_name)
check_same(plapply(1:2, state_fun, opt_name = opt_name, env_name = env_name),
           expected_state, "options/env plapply alpha")
check_same(plapplyLB(1:2, state_fun, opt_name = opt_name, env_name = env_name),
           expected_state, "options/env plapplyLB alpha")
do.call(options, named_list("beta", opt_name))
do.call(Sys.setenv, named_list("beta", env_name))
expected_state <- lapply(1:2, state_fun, opt_name = opt_name, env_name = env_name)
check_same(plapply(1:2, state_fun, opt_name = opt_name, env_name = env_name),
           expected_state, "options/env plapply beta")
check_same(plapplyLB(1:2, state_fun, opt_name = opt_name, env_name = env_name),
           expected_state, "options/env plapplyLB beta")
do.call(options, named_list(NULL, opt_name))
Sys.unsetenv(env_name)
expected_state <- lapply(1:2, state_fun, opt_name = opt_name, env_name = env_name)
check_same(plapply(1:2, state_fun, opt_name = opt_name, env_name = env_name),
           expected_state, "options/env plapply unset")
check_same(plapplyLB(1:2, state_fun, opt_name = opt_name, env_name = env_name),
           expected_state, "options/env plapplyLB unset")
cat("consistency checks passed\n\n")

# Warm workers and package namespaces only. The data scenarios remain measured.
invisible(plapply(seq_len(workers), identity))
invisible(plapplyLB(seq_len(workers), identity))

cat("Scenario 1: large immutable global vector, CPU-heavy equal-sized jobs\n")
big <- sin(seq_len(big_n) / 1000)
starts <- as.integer(seq(1L, big_n - window_n - 10L, length.out = tasks_n))
job_equal <- function(i) {
  idx <- starts[[i]] + seq.int(0L, window_n - 1L)
  sum(vapply(seq_len(reps_n), function(r) {
    z <- big[idx]
    sum(sqrt(abs(z)) + log1p(abs(z)) + cos(z * r))
  }, numeric(1L)))
}
expected <- bench("large_global_lapply", lapply(seq_len(tasks_n), job_equal))
got <- bench("large_global_plapply_cold", plapply(seq_len(tasks_n), job_equal))
check_same(got, expected, "large_global_plapply_cold")
got <- bench("large_global_plapply_warm", plapply(seq_len(tasks_n), job_equal))
check_same(got, expected, "large_global_plapply_warm")
got <- bench("large_global_plapplyLB_after_cache", plapplyLB(seq_len(tasks_n), job_equal))
check_same(got, expected, "large_global_plapplyLB_after_cache")
got <- bench("large_global_plapplyLB_warm", plapplyLB(seq_len(tasks_n), job_equal))
check_same(got, expected, "large_global_plapplyLB_warm")
cat("done\n\n")

cat("Scenario 2: large X list, each element processed independently\n")
X <- lapply(seq_len(list_items), function(i) {
  base <- seq_len(list_len) + i
  sin(base / 1000)
})
names(X) <- paste0("v", seq_along(X))
job_x <- function(x) {
  c(
    total = sum(vapply(seq_len(list_reps), function(r) {
      sum(sqrt(abs(x + r / 1000)) + log1p(abs(x)))
    }, numeric(1L))),
    shared = as.numeric(mori::is_shared(x))
  )
}
expected <- bench("large_X_lapply", lapply(X, job_x))
got <- bench("large_X_plapply_cold", plapply(X, job_x))
check_same(lapply(got, `[`, "total"), lapply(expected, `[`, "total"), "large_X_plapply_cold")
got <- bench("large_X_plapply_warm", plapply(X, job_x))
check_same(lapply(got, `[`, "total"), lapply(expected, `[`, "total"), "large_X_plapply_warm")
got <- bench("large_X_plapplyLB_after_cache", plapplyLB(X, job_x))
check_same(lapply(got, `[`, "total"), lapply(expected, `[`, "total"), "large_X_plapplyLB_after_cache")
cat("done\n\n")

cat("Scenario 3: irregular task durations for load balancing\n")
irregular <- sort(rep(seq(0.005, 0.08, length.out = 16L), length.out = tasks_n), decreasing = TRUE)
job_irregular <- function(i) {
  Sys.sleep(irregular[[i]])
  idx <- starts[[((i - 1L) %% length(starts)) + 1L]] + seq.int(0L, min(49999L, window_n - 1L))
  sum(big[idx] * big[idx])
}
expected <- bench("irregular_lapply", lapply(seq_len(tasks_n), job_irregular))
got <- bench("irregular_plapply", plapply(seq_len(tasks_n), job_irregular))
check_same(got, expected, "irregular_plapply")
got <- bench("irregular_plapplyLB", plapplyLB(seq_len(tasks_n), job_irregular))
check_same(got, expected, "irregular_plapplyLB")
cat("done\n\n")

results <- do.call(rbind, results)
print(results, row.names = FALSE)

out <- Sys.getenv("PLAPMM_BENCH_OUT", "")
if (nzchar(out)) {
  write.csv(results, out, row.names = FALSE)
  cat("\nwrote:", normalizePath(out, mustWork = FALSE), "\n")
}

invisible(results)
