library(plapMM)

test_workers <- suppressWarnings(as.integer(Sys.getenv("PLAPMM_TEST_WORKERS", "2")))
if (is.na(test_workers) || test_workers < 1L) {
  test_workers <- 2L
}

old_options <- options(
  plapMM.workers = test_workers,
  plapMM.share_min_bytes = 0,
  plapMM.lb_chunks_per_worker = 4L
)
on.exit(options(old_options), add = TRUE)
on.exit({ plapMM:::plapMM_shutdown(); Sys.sleep(1) }, add = TRUE)

same <- function(x, y) {
  ok <- isTRUE(all.equal(x, y, check.attributes = TRUE))
  if (!ok) {
    str(list(observed = x, expected = y))
  }
  stopifnot(ok)
}

same_set <- function(x, y) {
  same(sort(unlist(x, use.names = FALSE)), sort(unlist(y, use.names = FALSE)))
}

named_list <- function(value, nm) {
  out <- list(value)
  names(out) <- nm
  out
}

stopifnot(identical(names(formals(plapply)), c("X", "FUN", "...")))
stopifnot(identical(names(formals(plapplyLB)), c("X", "FUN", "...")))

both <- list(plapply = plapply, plapplyLB = plapplyLB)

for (nm in names(both)) {
  f <- both[[nm]]

  x <- structure(1:10, names = letters[1:10])
  same(f(x, function(z) z * z), lapply(x, function(z) z * z))

  same(f(1:4, "sqrt"), lapply(1:4, "sqrt"))

  same(
    f(1:5, function(z, a, b = 1) z + a + b, a = 10, b = 2),
    lapply(1:5, function(z, a, b = 1) z + a + b, a = 10, b = 2)
  )

  offset <- 100
  helper <- function(z) z + offset
  same(
    f(1:6, function(z) helper(z)),
    lapply(1:6, function(z) helper(z))
  )

  local_fun <- local({
    scale <- 3
    function(z) z * scale
  })
  same(
    f(1:6, function(z) local_fun(z)),
    lapply(1:6, function(z) local_fun(z))
  )

  df <- data.frame(a = 1:4, b = 5:8)
  same(f(df, sum), lapply(df, sum))

  chars <- c(a = "a", b = "bb", c = "ccc")
  same(f(chars, nchar), lapply(chars, nchar))

  mixed <- list(a = 1:3, b = letters[1:2], c = NULL)
  same(f(mixed, identity), lapply(mixed, identity))

  exprs <- expression(1 + 1, sqrt(16), paste("a", "b"))
  same(f(exprs, eval), lapply(exprs, eval))

  same(f(1:4, "+", 5), lapply(1:4, "+", 5))

  err <- tryCatch(f(list(1, "x", 2), log), error = function(e) e)
  stopifnot(inherits(err, "error"))
}

# Worker bootstrap should not rely on non-exported helper functions already
# being present inside fresh mirai daemon sessions.
same(plapply(seq_len(2), identity), lapply(seq_len(2), identity))
same(plapplyLB(seq_len(2), identity), lapply(seq_len(2), identity))

# Preparing globals for shared-memory transport must not replace objects in
# the caller's global environment.
global_before <- seq_len(100000)
global_big <- global_before
for (nm in names(both)) {
  f <- both[[nm]]
  same(f(1:3, function(i) global_big[[i]]), lapply(1:3, function(i) global_big[[i]]))
  stopifnot(identical(global_big, global_before))
  stopifnot(!mori::is_shared(global_big))
}

# Namespaced package calls should work without attaching the package.
if (requireNamespace("splines", quietly = TRUE)) {
  for (nm in names(both)) {
    f <- both[[nm]]
    same(
      f(1:3, function(i) ncol(splines::bs(seq_len(30) + i, df = 5))),
      lapply(1:3, function(i) ncol(splines::bs(seq_len(30) + i, df = 5)))
    )
  }
}

# Captured function objects from a package namespace should bring that namespace
# to the worker without requiring an explicit user import list.
if (requireNamespace("splines", quietly = TRUE)) {
  ns_fun <- splines::ns
  for (nm in names(both)) {
    f <- both[[nm]]
    same(
      f(1:3, function(i) ncol(ns_fun(seq_len(20) + i, df = 4))),
      lapply(1:3, function(i) ncol(ns_fun(seq_len(20) + i, df = 4)))
    )
  }
}


# Caller session state should be mirrored on already-running workers: attached
# package search-path order, loaded namespaces, options(), Sys.getenv(),
# .libPaths(), and working directory.
attached_pkgs <- function() {
  out <- search()[startsWith(search(), "package:")]
  out <- sub("^package:", "", out)
  out[out != "base"]
}

if (requireNamespace("grid", quietly = TRUE)) {
  # Load a namespace without attaching it. plapply() should still synchronize it
  # without the user adding imports or package lists.
  requireNamespace("grid", quietly = TRUE)
  for (nm in names(both)) {
    f <- both[[nm]]
    got <- unlist(f(1:2, function(i) "grid" %in% loadedNamespaces()), use.names = FALSE)
    stopifnot(all(got))
  }
}

for (nm in names(both)) {
  f <- both[[nm]]
  same(
    f(1:2, function(i) .libPaths()),
    lapply(1:2, function(i) .libPaths())
  )
  same(
    f(1:2, function(i) getwd()),
    lapply(1:2, function(i) getwd())
  )
}

opt_name <- paste0("plapMM.test.option.", Sys.getpid())
env_name <- paste0("PLAPMM_TEST_ENV_SYNC_", Sys.getpid())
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
for (nm in names(both)) {
  f <- both[[nm]]
  same(
    f(1:2, state_fun, opt_name = opt_name, env_name = env_name),
    lapply(1:2, state_fun, opt_name = opt_name, env_name = env_name)
  )
}

# Update after daemons are already running. The next call should see the new
# caller-side values.
do.call(options, named_list("beta", opt_name))
do.call(Sys.setenv, named_list("beta", env_name))
for (nm in names(both)) {
  f <- both[[nm]]
  same(
    f(1:2, state_fun, opt_name = opt_name, env_name = env_name),
    lapply(1:2, state_fun, opt_name = opt_name, env_name = env_name)
  )
}

do.call(options, named_list(NULL, opt_name))
Sys.unsetenv(env_name)
for (nm in names(both)) {
  f <- both[[nm]]
  same(
    f(1:2, state_fun, opt_name = opt_name, env_name = env_name),
    lapply(1:2, state_fun, opt_name = opt_name, env_name = env_name)
  )
}

# Package synchronization after daemons already exist: attach packages after
# the warm-up and use unqualified symbols inside FUN, as with ordinary lapply().
if (requireNamespace("splines", quietly = TRUE)) {
  suppressPackageStartupMessages(library(splines))
  for (nm in names(both)) {
    f <- both[[nm]]
    same(
      f(1:3, function(i) ncol(ns(seq_len(20) + i, df = 4))),
      lapply(1:3, function(i) ncol(ns(seq_len(20) + i, df = 4)))
    )
  }
}

if (requireNamespace("tools", quietly = TRUE)) {
  suppressPackageStartupMessages(library(tools))
  files <- c("a.csv", "b.txt", "c.rds")
  for (nm in names(both)) {
    f <- both[[nm]]
    same(
      f(seq_along(files), function(i) file_ext(files[[i]])),
      lapply(seq_along(files), function(i) file_ext(files[[i]]))
    )
  }
}

# Attached package detection should apply when the user explicitly attaches
# mori and uses an unqualified symbol.
suppressPackageStartupMessages(library(mori))
large_for_unqualified_mori <- seq_len(100000)
for (nm in names(both)) {
  f <- both[[nm]]
  got <- unlist(f(1:4, function(i) is_shared(large_for_unqualified_mori)), use.names = FALSE)
  stopifnot(all(got))
}


# Attached packages should be mirrored in the caller's search-path order.
caller_attached <- attached_pkgs()
for (nm in names(both)) {
  f <- both[[nm]]
  got <- f(1L, function(i) {
    out <- search()[startsWith(search(), "package:")]
    out <- sub("^package:", "", out)
    out[out != "base"]
  })[[1L]]
  same(got, caller_attached)
}

# Large global should be converted to a mori shared object inside workers.
big <- seq_len(100000)
for (nm in names(both)) {
  f <- both[[nm]]
  got <- unlist(f(1:4, function(i) mori::is_shared(big) && big[[i]] == i), use.names = FALSE)
  stopifnot(all(got))
}

# A large X list should reach workers as shared sub-objects where mori supports it.
X <- list(a = seq_len(100000), b = seq_len(100000) + 1L, c = seq_len(100000) + 2L)
for (nm in names(both)) {
  f <- both[[nm]]
  got <- unlist(f(X, function(x) mori::is_shared(x) && length(x) == 100000L), use.names = FALSE)
  stopifnot(all(got))
}

# Load-balanced path should preserve order despite irregular durations.
irregular <- structure(6:1, names = letters[1:6])
same(
  plapplyLB(irregular, function(z) { Sys.sleep(z / 100); z * 2 }),
  lapply(irregular, function(z) { Sys.sleep(z / 100); z * 2 })
)

# Even if a caller only cared about value sets, the load-balanced result values
# should match lapply().
same_set(
  plapplyLB(irregular, function(z) { Sys.sleep(z / 100); z * 3 }),
  lapply(irregular, function(z) { Sys.sleep(z / 100); z * 3 })
)
