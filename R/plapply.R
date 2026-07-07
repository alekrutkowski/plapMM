# Internal package state. Only plapply() and plapplyLB() are exported.
.plapMM_state <- new.env(parent = emptyenv())
.plapMM_state$profiles <- list()
.plapMM_state$share_cache <- new.env(parent = emptyenv())
.plapMM_state$share_counter <- 0

#' Parallel lapply
#'
#' `plapply()` is intended as a drop-in replacement for `base::lapply()`.
#' It evaluates `FUN` over `X` in parallel using local `mirai` daemon
#' processes. Automatically detected globals and large supported inputs are
#' prepared for compact shared-memory transfer with `mori` where this is likely
#' to be beneficial.
#'
#' @param X a vector, list, expression, or other object accepted by
#'   `base::lapply()`.
#' @param FUN the function to be applied to each element of `X`.
#' @param ... optional arguments passed to `FUN`.
#'
#' @return A list of the same length and names as `X`.
#' @export
plapply <- function(X, FUN, ...) {
  .plapMM_lapply(X, FUN, list(...), load_balance = FALSE)
}

#' Load-balancing parallel lapply
#'
#' `plapplyLB()` has the same user-facing interface as `base::lapply()` and
#' `plapply()`, but uses dispatcher-backed load-balanced scheduling. It is
#' usually preferable when task durations are heterogeneous. Results are
#' returned in input order.
#'
#' @inheritParams plapply
#' @return A list of the same length and names as `X`.
#' @export
plapplyLB <- function(X, FUN, ...) {
  .plapMM_lapply(X, FUN, list(...), load_balance = TRUE)
}

.plapMM_lapply <- function(X, FUN, dots, load_balance) {
  FUN <- match.fun(FUN)
  xinfo <- .plapMM_normalize_x(X)
  n <- xinfo$n

  if (n == 0L) {
    out <- vector("list", 0L)
    names(out) <- xinfo$names
    return(out)
  }

  workers <- min(.plapMM_workers(), n)

  # For a single worker, use the same already-forced dots as the parallel path.
  if (workers <= 1L) {
    out <- .plapMM_lapply_local(xinfo, FUN, dots)
    names(out) <- xinfo$names
    return(out)
  }

  prep <- .plapMM_prepare(FUN, dots)
  session <- .plapMM_session_state(prep$packages)
  profile <- .plapMM_profile(load_balance)
  attached_sig <- .plapMM_attached_sig(session$packages$attached)
  .plapMM_ensure_daemons(profile, workers, dispatcher = load_balance,
                         attached_sig = attached_sig)
  .plapMM_ensure_worker_setup(profile, session, workers,
                              dispatcher = load_balance)

  chunks <- .plapMM_chunks(n, workers, load_balance)
  X_shared <- .plapMM_share_if_big(xinfo$data)
  index_mode <- .plapMM_is_shared(X_shared)

  # For load-balanced runs with many chunks, avoid repeatedly serializing the
  # function, captured globals, and dots. Export the task payload once per
  # daemon and submit tiny chunk jobs afterwards.
  use_payload <- isTRUE(load_balance) && length(chunks) > workers
  if (use_payload) {
    payload <- list(fun = prep$fun, dots = prep$dots)
    if (index_mode) {
      payload$X <- X_shared
    }
    .plapMM_set_worker_payload(profile, payload, workers,
                               dispatcher = load_balance)
  }

  jobs <- vector("list", length(chunks))

  if (index_mode) {
    if (use_payload) {
      worker <- .plapMM_worker_chunk_index_payload
      for (i in seq_along(chunks)) {
        idx <- chunks[[i]]
        jobs[[i]] <- mirai::mirai(
          worker(idx),
          worker = worker,
          idx = idx,
          .compute = profile
        )
      }
    } else {
      worker <- .plapMM_worker_chunk_index
      for (i in seq_along(chunks)) {
        idx <- chunks[[i]]
        jobs[[i]] <- mirai::mirai(
          worker(idx, X, fun, dots),
          worker = worker,
          idx = idx,
          X = X_shared,
          fun = prep$fun,
          dots = prep$dots,
          .compute = profile
        )
      }
    }
  } else {
    if (use_payload) {
      worker <- .plapMM_worker_chunk_values_payload
      for (i in seq_along(chunks)) {
        idx <- chunks[[i]]
        x_chunk <- .plapMM_subset_as_list(xinfo, idx)
        x_chunk <- .plapMM_share_if_big(x_chunk)
        jobs[[i]] <- mirai::mirai(
          worker(x_chunk),
          worker = worker,
          x_chunk = x_chunk,
          .compute = profile
        )
      }
    } else {
      worker <- .plapMM_worker_chunk_values
      for (i in seq_along(chunks)) {
        idx <- chunks[[i]]
        x_chunk <- .plapMM_subset_as_list(xinfo, idx)
        x_chunk <- .plapMM_share_if_big(x_chunk)
        jobs[[i]] <- mirai::mirai(
          worker(x_chunk, fun, dots),
          worker = worker,
          x_chunk = x_chunk,
          fun = prep$fun,
          dots = prep$dots,
          .compute = profile
        )
      }
    }
  }

  pieces <- mirai::collect_mirai(jobs, options = ".stop")

  out <- vector("list", n)
  for (i in seq_along(chunks)) {
    out[chunks[[i]]] <- pieces[[i]]
  }
  names(out) <- xinfo$names
  out
}

.plapMM_lapply_local <- function(xinfo, FUN, dots) {
  vals <- .plapMM_subset_as_list(xinfo, seq_len(xinfo$n))
  if (length(dots)) {
    lapply(vals, function(x) do.call(FUN, c(list(x), dots)))
  } else {
    lapply(vals, FUN)
  }
}

.plapMM_worker_chunk_index <- function(idx, X, fun, dots) {
  if (base::length(dots)) {
    base::lapply(idx, function(i) base::do.call(fun, base::c(base::list(X[[i]]), dots)))
  } else {
    base::lapply(idx, function(i) fun(X[[i]]))
  }
}

.plapMM_worker_chunk_values <- function(x_chunk, fun, dots) {
  if (base::length(dots)) {
    base::lapply(x_chunk, function(x) base::do.call(fun, base::c(base::list(x), dots)))
  } else {
    base::lapply(x_chunk, fun)
  }
}

.plapMM_worker_chunk_index_payload <- function(idx) {
  payload <- base::get(".plapMM_payload", envir = base::globalenv(), inherits = FALSE)
  X <- payload$X
  fun <- payload$fun
  dots <- payload$dots
  if (base::length(dots)) {
    base::lapply(idx, function(i) base::do.call(fun, base::c(base::list(X[[i]]), dots)))
  } else {
    base::lapply(idx, function(i) fun(X[[i]]))
  }
}

.plapMM_worker_chunk_values_payload <- function(x_chunk) {
  payload <- base::get(".plapMM_payload", envir = base::globalenv(), inherits = FALSE)
  fun <- payload$fun
  dots <- payload$dots
  if (base::length(dots)) {
    base::lapply(x_chunk, function(x) base::do.call(fun, base::c(base::list(x), dots)))
  } else {
    base::lapply(x_chunk, fun)
  }
}

.plapMM_worker_setup <- function(session) {
  # Synchronize worker processes with the caller session for lapply-like
  # evaluation. Keep this closure self-contained: it is serialized to clean
  # mirai daemons before the package namespace need be attached there.
  strict_options <- base::isTRUE(session$strict_options)
  strict_envvars <- base::isTRUE(session$strict_envvars)

  named_arg <- function(nm, value) {
    out <- base::list(value)
    base::names(out) <- nm
    out
  }

  set_one_option <- function(nm, value) {
    base::tryCatch({
      base::do.call(base::options, named_arg(nm, value))
      TRUE
    }, error = function(e) FALSE)
  }

  set_one_envvar <- function(nm, value) {
    base::tryCatch({
      ans <- base::do.call(base::Sys.setenv, named_arg(nm, value))
      base::isTRUE(ans[[1L]]) || base::identical(ans[[1L]], TRUE)
    }, error = function(e) FALSE)
  }

  libpaths <- session$libpaths
  if (base::is.character(libpaths) && base::length(libpaths)) {
    current_libpaths <- .libPaths()
    if (!base::identical(current_libpaths, libpaths)) {
      .libPaths(libpaths)
    }
  }

  wd <- session$wd
  if (base::is.character(wd) && base::length(wd) == 1L &&
      base::nzchar(wd) && base::dir.exists(wd)) {
    base::try(base::setwd(wd), silent = TRUE)
  }

  envvars <- session$env
  if (base::is.null(envvars)) {
    envvars <- base::character()
  }
  envvars <- envvars[base::nzchar(base::names(envvars))]
  old_env_names <- if (base::exists(".plapMM_env_names", envir = base::globalenv(),
                                    inherits = FALSE)) {
    base::get(".plapMM_env_names", envir = base::globalenv(), inherits = FALSE)
  } else {
    base::character()
  }
  drop_env <- base::setdiff(old_env_names, base::names(envvars))
  if (base::length(drop_env)) {
    base::try(base::Sys.unsetenv(drop_env), silent = TRUE)
  }
  failed_env <- base::character()
  if (base::length(envvars)) {
    for (nm in base::names(envvars)) {
      if (!base::isTRUE(set_one_envvar(nm, envvars[[nm]]))) {
        failed_env <- base::c(failed_env, nm)
      }
    }
  }
  base::assign(".plapMM_env_names", base::setdiff(base::names(envvars), failed_env),
               envir = base::globalenv())
  base::assign(".plapMM_env_failed", failed_env, envir = base::globalenv())
  if (strict_envvars && base::length(failed_env)) {
    base::stop("could not synchronize environment variables on worker: ",
               base::paste(failed_env, collapse = ", "), call. = FALSE)
  }

  packages <- session$packages
  namespaces <- packages$namespaces
  namespaces <- base::unique(namespaces[base::nzchar(namespaces)])
  namespaces <- base::setdiff(namespaces, "base")
  if (base::length(namespaces)) {
    loaded <- base::loadedNamespaces()
    for (pkg in namespaces) {
      if (!pkg %in% loaded) {
        ok <- base::suppressPackageStartupMessages(
          base::requireNamespace(pkg, quietly = TRUE)
        )
        if (!base::isTRUE(ok)) {
          base::stop("package namespace not available on worker: ", pkg, call. = FALSE)
        }
        loaded <- base::c(loaded, pkg)
      }
    }
  }

  attached <- packages$attached
  attached <- base::unique(attached[base::nzchar(attached)])
  attached <- base::setdiff(attached, "base")
  current_attached <- base::search()[base::startsWith(base::search(), "package:")]
  current_attached <- base::sub("^package:", "", current_attached)
  current_attached <- current_attached[current_attached != "base"]

  # To mirror the caller search path precisely, detach all currently attached
  # non-base packages from the worker search path and reattach the caller's
  # package list in reverse search-path order. Namespaces remain loaded.
  if (base::length(current_attached)) {
    for (pkg in current_attached) {
      search_name <- base::paste0("package:", pkg)
      if (search_name %in% base::search()) {
        base::try(
          base::detach(search_name, character.only = TRUE, unload = FALSE),
          silent = TRUE
        )
      }
    }
  }

  if (base::length(attached)) {
    for (pkg in base::rev(attached)) {
      ok <- base::tryCatch({
        base::suppressPackageStartupMessages(
          base::library(pkg, character.only = TRUE, quietly = TRUE,
                        warn.conflicts = FALSE)
        )
        TRUE
      }, error = function(e) FALSE)
      if (!base::isTRUE(ok)) {
        base::stop("package not available on worker: ", pkg, call. = FALSE)
      }
    }
  }

  got_attached <- base::search()[base::startsWith(base::search(), "package:")]
  got_attached <- base::sub("^package:", "", got_attached)
  got_attached <- got_attached[got_attached != "base"]
  if (!base::identical(got_attached, attached)) {
    base::stop("could not mirror attached package order on worker", call. = FALSE)
  }

  opts <- session$options
  if (base::is.null(opts)) {
    opts <- base::list()
  }
  old_opt_names <- if (base::exists(".plapMM_option_names", envir = base::globalenv(),
                                    inherits = FALSE)) {
    base::get(".plapMM_option_names", envir = base::globalenv(), inherits = FALSE)
  } else {
    base::character()
  }
  drop_opts <- base::setdiff(old_opt_names, base::names(opts))
  if (base::length(drop_opts)) {
    for (nm in drop_opts) {
      set_one_option(nm, NULL)
    }
  }
  failed_opts <- base::character()
  if (base::length(opts)) {
    for (nm in base::names(opts)) {
      if (!base::isTRUE(set_one_option(nm, opts[[nm]]))) {
        failed_opts <- base::c(failed_opts, nm)
      }
    }
  }
  base::assign(".plapMM_option_names", base::setdiff(base::names(opts), failed_opts),
               envir = base::globalenv())
  base::assign(".plapMM_option_failed", failed_opts, envir = base::globalenv())
  if (strict_options && base::length(failed_opts)) {
    base::stop("could not synchronize options on worker: ",
               base::paste(failed_opts, collapse = ", "), call. = FALSE)
  }

  TRUE
}

.plapMM_worker_set_payload <- function(payload) {
  base::assign(".plapMM_payload", payload, envir = base::globalenv())
  TRUE
}

# These worker closures are serialized to mirai daemon R sessions. Keep their
# environments at baseenv() so they do not depend on non-exported plapMM helpers
# being present before the task starts.
environment(.plapMM_worker_chunk_index) <- baseenv()
environment(.plapMM_worker_chunk_values) <- baseenv()
environment(.plapMM_worker_chunk_index_payload) <- baseenv()
environment(.plapMM_worker_chunk_values_payload) <- baseenv()
environment(.plapMM_worker_setup) <- baseenv()
environment(.plapMM_worker_set_payload) <- baseenv()

.plapMM_normalize_x <- function(X) {
  if (is.data.frame(X)) {
    data <- X
    kind <- "list"
  } else if (is.object(X) && !is.atomic(X)) {
    data <- as.list(X)
    kind <- "list"
  } else if (is.list(X)) {
    data <- X
    kind <- "list"
  } else if (is.atomic(X) && .plapMM_plain_atomic(X)) {
    data <- X
    kind <- "atomic"
  } else {
    data <- as.list(X)
    kind <- "list"
  }

  list(
    data = data,
    kind = kind,
    n = length(data),
    names = names(data)
  )
}

.plapMM_plain_atomic <- function(x) {
  at <- attributes(x)
  is.null(at) || identical(names(at), "names")
}

.plapMM_subset_as_list <- function(xinfo, idx) {
  if (xinfo$kind == "atomic") {
    as.list(xinfo$data[idx])
  } else {
    as.list(xinfo$data[idx])
  }
}

.plapMM_workers <- function() {
  opt <- .plapMM_option("workers", legacy = "plap.workers", default = NULL)
  if (!is.null(opt)) {
    n <- suppressWarnings(as.integer(opt[1L]))
    if (!is.na(n) && n >= 1L) {
      return(n)
    }
  }

  env <- Sys.getenv("PLAPMM_WORKERS", "")
  if (!nzchar(env)) {
    env <- Sys.getenv("PLAP_WORKERS", "")
  }
  if (nzchar(env)) {
    n <- suppressWarnings(as.integer(env[1L]))
    if (!is.na(n) && n >= 1L) {
      return(n)
    }
  }

  cores <- .plapMM_detect_cores()
  if (is.na(cores) || cores < 2L) {
    return(1L)
  }
  max(1L, cores - 1L)
}

.plapMM_detect_cores <- function() {
  env_n <- suppressWarnings(as.integer(Sys.getenv("NUMBER_OF_PROCESSORS", "")))
  if (!is.na(env_n) && env_n > 0L) {
    return(env_n)
  }

  if (file.exists("/proc/cpuinfo")) {
    cpuinfo <- tryCatch(readLines("/proc/cpuinfo", warn = FALSE), error = function(e) character())
    n <- sum(grepl("^processor\\s*:", cpuinfo))
    if (!is.na(n) && n > 0L) {
      return(as.integer(n))
    }
  }

  n <- tryCatch(
    suppressWarnings(as.integer(system2("getconf", "_NPROCESSORS_ONLN", stdout = TRUE, stderr = FALSE)[1L])),
    error = function(e) NA_integer_
  )
  if (!is.na(n) && n > 0L) {
    return(n)
  }

  n <- tryCatch(
    suppressWarnings(as.integer(system2("sysctl", c("-n", "hw.ncpu"), stdout = TRUE, stderr = FALSE)[1L])),
    error = function(e) NA_integer_
  )
  if (!is.na(n) && n > 0L) {
    return(n)
  }

  2L
}

.plapMM_profile <- function(load_balance) {
  suffix <- if (load_balance) "lb" else "static"
  paste0("plapMM_", suffix, "_", Sys.getpid())
}

.plapMM_ensure_daemons <- function(profile, workers, dispatcher, attached_sig) {
  current <- .plapMM_state$profiles[[profile]]
  ok <- FALSE

  if (isTRUE(tryCatch(mirai::daemons_set(.compute = profile), error = function(e) FALSE))) {
    inf <- tryCatch(mirai::info(.compute = profile), error = function(e) NULL)
    connections <- NA_integer_
    if (!is.null(inf)) {
      connections <- suppressWarnings(as.integer(inf[["connections"]]))
      if (is.na(connections)) {
        connections <- suppressWarnings(as.integer(inf[["Connections"]]))
      }
    }
    ok <- !is.na(connections) && connections >= workers &&
      !is.null(current) &&
      identical(current$workers, workers) &&
      identical(current$dispatcher, dispatcher) &&
      identical(current$attached_sig, attached_sig)
  }

  if (ok) {
    return(invisible(TRUE))
  }

  if (isTRUE(tryCatch(mirai::daemons_set(.compute = profile), error = function(e) FALSE))) {
    try(mirai::daemons(0L, .compute = profile), silent = TRUE)
  }

  memory <- .plapMM_option("memory", legacy = "plap.memory", default = NULL)
  if (is.null(memory)) {
    mirai::daemons(workers, dispatcher = dispatcher, .compute = profile)
  } else {
    mirai::daemons(workers, dispatcher = dispatcher, memory = memory, .compute = profile)
  }

  .plapMM_state$profiles[[profile]] <- list(
    workers = workers,
    dispatcher = dispatcher,
    attached_sig = attached_sig,
    setup_sig = NULL
  )
  invisible(TRUE)
}

.plapMM_ensure_worker_setup <- function(profile, session, workers, dispatcher) {
  sig <- .plapMM_setup_sig(session)
  current <- .plapMM_state$profiles[[profile]]
  if (!is.null(current) && identical(current$setup_sig, sig)) {
    return(invisible(TRUE))
  }

  setup <- .plapMM_worker_setup
  mp <- suppressWarnings(mirai::everywhere(
    setup(session),
    .args = list(
      setup = setup,
      session = session
    ),
    .min = workers,
    .compute = profile
  ))
  invisible(suppressWarnings(mirai::collect_mirai(mp, options = ".stop")))

  current <- .plapMM_state$profiles[[profile]]
  current$setup_sig <- sig
  .plapMM_state$profiles[[profile]] <- current
  invisible(TRUE)
}

.plapMM_set_worker_payload <- function(profile, payload, workers, dispatcher) {
  setter <- .plapMM_worker_set_payload
  mp <- suppressWarnings(mirai::everywhere(
    setter(payload),
    .args = list(setter = setter, payload = payload),
    .min = workers,
    .compute = profile
  ))
  invisible(suppressWarnings(mirai::collect_mirai(mp, options = ".stop")))
  invisible(TRUE)
}

.plapMM_chunks <- function(n, workers, load_balance) {
  if (load_balance) {
    cpw <- .plapMM_option("lb_chunks_per_worker", legacy = "plap.lb_chunks_per_worker", default = 4L)
    cpw <- suppressWarnings(as.integer(cpw[1L]))
    if (is.na(cpw) || cpw < 1L) {
      cpw <- 4L
    }
    chunks <- min(n, max(workers, workers * cpw))
  } else {
    chunks <- min(n, workers)
  }
  .plapMM_split_indices(n, chunks)
}

.plapMM_split_indices <- function(n, chunks) {
  chunks <- max(1L, min(as.integer(chunks), n))
  sizes <- rep.int(n %/% chunks, chunks)
  extra <- n %% chunks
  if (extra > 0L) {
    sizes[seq_len(extra)] <- sizes[seq_len(extra)] + 1L
  }
  starts <- cumsum(c(1L, sizes[-length(sizes)]))
  Map(seq.int, starts, starts + sizes - 1L)
}

.plapMM_prepare <- function(FUN, dots) {
  state <- .plapMM_analysis_state()
  .plapMM_analyze_closure(FUN, state)

  dot_funs <- .plapMM_top_level_closures(dots)
  for (fn in dot_funs) {
    .plapMM_analyze_closure(fn, state)
  }

  .plapMM_fill_env_clones(state)

  dots2 <- lapply(dots, .plapMM_prepare_value, state = state)
  names(dots2) <- names(dots)

  list(
    fun = .plapMM_prepare_value(FUN, state),
    dots = dots2,
    packages = .plapMM_package_state(state$namespaces)
  )
}

.plapMM_analysis_state <- function() {
  state <- new.env(parent = emptyenv())
  state$env_orig <- list()
  state$env_clone <- list()
  state$needed <- list()
  state$seen_funs <- list()
  state$namespaces <- character()
  state
}

.plapMM_analyze_closure <- function(fun, state) {
  .plapMM_record_namespaces_value(state, fun)
  if (!.plapMM_is_closure(fun) || !.plapMM_should_export_env(environment(fun))) {
    return(invisible(NULL))
  }
  if (.plapMM_seen_fun(state, fun)) {
    return(invisible(NULL))
  }

  globals <- .plapMM_find_globals(fun)
  globals <- unique(globals[!.plapMM_skip_name(globals)])

  for (nm in globals) {
    loc <- .plapMM_resolve(nm, environment(fun))
    if (!isTRUE(loc$found) || !.plapMM_should_export_env(loc$env)) {
      next
    }
    .plapMM_record_namespaces_value(state, loc$value)
    .plapMM_record_binding(state, loc$env, nm, loc$value)
    if (.plapMM_is_closure(loc$value)) {
      .plapMM_analyze_closure(loc$value, state)
    }
  }

  invisible(NULL)
}

.plapMM_find_globals <- function(fun) {
  fg <- tryCatch(get("findGlobals", envir = asNamespace("codetools"), inherits = FALSE),
                 error = function(e) NULL)
  if (is.function(fg)) {
    out <- tryCatch(fg(fun, merge = TRUE), error = function(e) character())
    return(out)
  }
  .plapMM_find_globals_fallback(fun)
}

.plapMM_find_globals_fallback <- function(fun) {
  if (!.plapMM_is_closure(fun)) {
    return(character())
  }
  body_names <- all.names(body(fun), functions = TRUE, unique = TRUE)
  formals_list <- formals(fun)
  default_names <- unique(unlist(lapply(formals_list, all.names, functions = TRUE, unique = TRUE),
                                 use.names = FALSE))
  formal_names <- names(formals_list)
  setdiff(unique(c(body_names, default_names)), formal_names)
}

.plapMM_skip_name <- function(x) {
  x %in% c("", "...", "..1", "..2", "..3", "..4", "..5", "..6", "..7", "..8", "..9") |
    grepl("^\\.\\.[0-9]+$", x)
}

.plapMM_resolve <- function(name, env) {
  repeat {
    if (exists(name, envir = env, inherits = FALSE)) {
      value <- get(name, envir = env, inherits = FALSE)
      return(list(found = TRUE, env = env, value = value))
    }
    if (identical(env, emptyenv())) {
      break
    }
    env <- parent.env(env)
  }
  list(found = FALSE, env = emptyenv(), value = NULL)
}

.plapMM_record_binding <- function(state, env, name, value) {
  pos <- .plapMM_needed_pos(state, env)
  if (pos == 0L) {
    values <- new.env(parent = emptyenv())
    state$needed <- c(state$needed, list(list(env = env, values = values)))
    pos <- length(state$needed)
  }
  if (!exists(name, envir = state$needed[[pos]]$values, inherits = FALSE)) {
    assign(name, value, envir = state$needed[[pos]]$values)
  }
  invisible(NULL)
}

.plapMM_needed_pos <- function(state, env) {
  for (i in seq_along(state$needed)) {
    if (identical(state$needed[[i]]$env, env)) {
      return(i)
    }
  }
  0L
}

.plapMM_seen_fun <- function(state, fun) {
  for (seen in state$seen_funs) {
    if (identical(seen, fun)) {
      return(TRUE)
    }
  }
  state$seen_funs <- c(state$seen_funs, list(fun))
  FALSE
}

.plapMM_is_closure <- function(x) {
  is.function(x) && identical(typeof(x), "closure")
}

.plapMM_should_export_env <- function(env) {
  if (identical(env, emptyenv()) || identical(env, baseenv())) {
    return(FALSE)
  }
  if (isNamespace(env)) {
    return(FALSE)
  }
  nm <- environmentName(env)
  if (startsWith(nm, "package:") || identical(nm, "Autoloads")) {
    return(FALSE)
  }
  TRUE
}

.plapMM_make_env_clone <- function(env, state) {
  if (!.plapMM_should_export_env(env)) {
    return(env)
  }

  pos <- .plapMM_env_pos(state, env)
  if (pos > 0L) {
    return(state$env_clone[[pos]])
  }

  parent <- if (identical(env, globalenv())) {
    globalenv()
  } else {
    .plapMM_make_env_clone(parent.env(env), state)
  }

  clone <- new.env(parent = parent)
  state$env_orig <- c(state$env_orig, list(env))
  state$env_clone <- c(state$env_clone, list(clone))
  clone
}

.plapMM_env_pos <- function(state, env) {
  for (i in seq_along(state$env_orig)) {
    if (identical(state$env_orig[[i]], env)) {
      return(i)
    }
  }
  0L
}

.plapMM_fill_env_clones <- function(state) {
  for (rec in state$needed) {
    clone <- .plapMM_make_env_clone(rec$env, state)
    nms <- ls(rec$values, all.names = TRUE)
    for (nm in nms) {
      val <- get(nm, envir = rec$values, inherits = FALSE)
      assign(nm, .plapMM_prepare_value(val, state), envir = clone)
    }
  }
  invisible(NULL)
}

.plapMM_prepare_value <- function(value, state) {
  .plapMM_record_namespaces_value(state, value)

  if (.plapMM_is_closure(value)) {
    return(.plapMM_clone_function(value, state))
  }

  if (is.list(value) && !is.data.frame(value) && length(value) <= .plapMM_list_scan_limit()) {
    has_fun <- any(vapply(value, .plapMM_is_closure, logical(1L)))
    if (has_fun) {
      value <- lapply(value, .plapMM_prepare_value, state = state)
    }
  }

  .plapMM_share_if_big(value)
}

.plapMM_clone_function <- function(fun, state) {
  if (!.plapMM_is_closure(fun) || !.plapMM_should_export_env(environment(fun))) {
    return(fun)
  }
  f <- fun
  environment(f) <- .plapMM_make_env_clone(environment(fun), state)
  f
}

.plapMM_top_level_closures <- function(x) {
  if (!length(x)) {
    return(list())
  }
  out <- vector("list", 0L)
  for (value in x) {
    if (.plapMM_is_closure(value)) {
      out[[length(out) + 1L]] <- value
    }
  }
  out
}

.plapMM_list_scan_limit <- function() {
  n <- .plapMM_option("max_list_scan", legacy = "plap.max_list_scan", default = 64L)
  n <- suppressWarnings(as.integer(n[1L]))
  if (is.na(n) || n < 0L) {
    64L
  } else {
    n
  }
}

.plapMM_share_if_big <- function(x) {
  if (.plapMM_is_shared(x)) {
    return(x)
  }
  if (!.plapMM_is_share_candidate(x)) {
    return(x)
  }

  min_bytes <- .plapMM_share_min_bytes()
  if (is.infinite(min_bytes)) {
    return(x)
  }

  size <- as.numeric(utils::object.size(x))
  if (min_bytes > 0 && size < min_bytes) {
    return(x)
  }

  use_cache <- isTRUE(.plapMM_option("cache_shared", legacy = "plap.cache_shared", default = TRUE))
  key <- ""
  if (use_cache) {
    key <- .plapMM_object_key(x, size)
    if (nzchar(key)) {
      cached <- .plapMM_cache_get(key)
      if (!is.null(cached)) {
        return(cached)
      }
    }
  }

  shared <- tryCatch(mori::share(x), error = function(e) x)

  if (use_cache && nzchar(key) && .plapMM_is_shared(shared)) {
    .plapMM_cache_put(key, x, shared, size)
  }

  shared
}

.plapMM_is_share_candidate <- function(x) {
  is.atomic(x) || is.list(x) || is.data.frame(x)
}

.plapMM_share_min_bytes <- function() {
  min_bytes <- .plapMM_option("share_min_bytes", legacy = "plap.share_min_bytes",
                              default = 33554432)
  env <- Sys.getenv("PLAPMM_SHARE_MIN_BYTES", "")
  if (!nzchar(env)) {
    env <- Sys.getenv("PLAP_SHARE_MIN_BYTES", "")
  }
  if (nzchar(env)) {
    min_bytes <- env
  }
  min_bytes <- suppressWarnings(as.numeric(min_bytes[1L]))
  if (is.na(min_bytes) || min_bytes < 0) {
    33554432
  } else {
    min_bytes
  }
}

.plapMM_is_shared <- function(x) {
  isTRUE(tryCatch(mori::is_shared(x), error = function(e) FALSE))
}

.plapMM_object_key <- function(x, size) {
  if (is.null(x) || is.environment(x)) {
    return("")
  }

  id <- tryCatch({
    out <- tracemem(x)
    untracemem(x)
    out
  }, error = function(e) "")

  if (!is.character(id) || length(id) != 1L || !nzchar(id)) {
    return("")
  }

  paste(typeof(x), length(x), as.character(size), id, sep = "|")
}

.plapMM_cache_get <- function(key) {
  cache <- .plapMM_state$share_cache
  if (!exists(key, envir = cache, inherits = FALSE)) {
    return(NULL)
  }

  entry <- get(key, envir = cache, inherits = FALSE)
  .plapMM_state$share_counter <- .plapMM_state$share_counter + 1
  entry$last <- .plapMM_state$share_counter
  assign(key, entry, envir = cache)
  entry$shared
}

.plapMM_cache_put <- function(key, original, shared, size) {
  cache <- .plapMM_state$share_cache
  .plapMM_state$share_counter <- .plapMM_state$share_counter + 1
  assign(
    key,
    list(original = original, shared = shared, size = size, last = .plapMM_state$share_counter),
    envir = cache
  )
  .plapMM_cache_prune()
  invisible(TRUE)
}

.plapMM_cache_prune <- function() {
  cache <- .plapMM_state$share_cache
  keys <- ls(cache, all.names = TRUE)
  max_entries <- .plapMM_option("cache_max_entries", legacy = "plap.cache_max_entries", default = 64L)
  max_entries <- suppressWarnings(as.integer(max_entries[1L]))
  if (is.na(max_entries) || max_entries < 1L) {
    if (length(keys)) {
      rm(list = keys, envir = cache)
    }
    return(invisible(TRUE))
  }

  if (length(keys) <= max_entries) {
    return(invisible(TRUE))
  }

  last <- vapply(keys, function(k) get(k, envir = cache, inherits = FALSE)$last, numeric(1L))
  drop <- keys[order(last)][seq_len(length(keys) - max_entries)]
  rm(list = drop, envir = cache)
  invisible(TRUE)
}

.plapMM_cache_clear <- function() {
  cache <- .plapMM_state$share_cache
  keys <- ls(cache, all.names = TRUE)
  if (length(keys)) {
    rm(list = keys, envir = cache)
  }
  .plapMM_state$share_counter <- 0
  invisible(TRUE)
}

.plapMM_record_namespaces_value <- function(state, value, depth = 0L) {
  if (depth > 2L) {
    return(invisible(NULL))
  }

  if (.plapMM_is_closure(value)) {
    env <- environment(value)
    if (isNamespace(env)) {
      nm <- environmentName(env)
      if (nzchar(nm)) {
        state$namespaces <- unique(c(state$namespaces, nm))
      }
    }
  }

  if (is.list(value) && length(value) > 0L && length(value) <= .plapMM_list_scan_limit()) {
    for (item in value) {
      .plapMM_record_namespaces_value(state, item, depth = depth + 1L)
    }
  }

  invisible(NULL)
}

.plapMM_package_state <- function(namespaces = character()) {
  s <- search()
  attached <- s[startsWith(s, "package:")]
  attached <- sub("^package:", "", attached)
  attached <- unique(attached[nzchar(attached) & attached != "base"])

  namespaces <- unique(c("mori", namespaces[nzchar(namespaces)]))
  namespaces <- namespaces[namespaces != "base"]

  sync_all <- .plapMM_bool_option(
    "sync_loaded_namespaces",
    legacy = "plap.sync_loaded_namespaces",
    env = c("PLAPMM_SYNC_LOADED_NAMESPACES", "PLAP_SYNC_LOADED_NAMESPACES"),
    default = TRUE
  )
  if (sync_all) {
    namespaces <- unique(c(namespaces, loadedNamespaces()))
    namespaces <- namespaces[nzchar(namespaces) & namespaces != "base"]
  }

  list(attached = attached, namespaces = unique(namespaces))
}

.plapMM_session_state <- function(packages) {
  list(
    packages = packages,
    libpaths = .libPaths(),
    wd = if (.plapMM_bool_option(
      "sync_working_directory",
      legacy = "plap.sync_working_directory",
      env = c("PLAPMM_SYNC_WORKING_DIRECTORY", "PLAP_SYNC_WORKING_DIRECTORY"),
      default = TRUE
    )) getwd() else NULL,
    options = if (.plapMM_bool_option(
      "sync_options",
      legacy = "plap.sync_options",
      env = c("PLAPMM_SYNC_OPTIONS", "PLAP_SYNC_OPTIONS"),
      default = TRUE
    )) .plapMM_options_state() else list(),
    env = if (.plapMM_bool_option(
      "sync_envvars",
      legacy = "plap.sync_envvars",
      env = c("PLAPMM_SYNC_ENVVARS", "PLAP_SYNC_ENVVARS"),
      default = TRUE
    )) .plapMM_env_state() else character(),
    strict_options = .plapMM_bool_option(
      "strict_option_sync",
      legacy = "plap.strict_option_sync",
      env = c("PLAPMM_STRICT_OPTION_SYNC", "PLAP_STRICT_OPTION_SYNC"),
      default = FALSE
    ),
    strict_envvars = .plapMM_bool_option(
      "strict_envvar_sync",
      legacy = "plap.strict_envvar_sync",
      env = c("PLAPMM_STRICT_ENVVAR_SYNC", "PLAP_STRICT_ENVVAR_SYNC"),
      default = FALSE
    )
  )
}

.plapMM_options_state <- function() {
  opts <- options()
  nms <- names(opts)
  keep <- nzchar(nms)
  opts <- opts[keep]
  if (!length(opts)) {
    return(list())
  }
  keep <- vapply(opts, .plapMM_is_serializable, logical(1L))
  opts <- opts[keep]
  if (!length(opts)) {
    return(list())
  }
  opts[order(names(opts))]
}

.plapMM_env_state <- function() {
  env <- Sys.getenv()
  env <- env[nzchar(names(env))]
  if (!length(env)) {
    return(character())
  }
  env[order(names(env))]
}

.plapMM_is_serializable <- function(x) {
  isTRUE(tryCatch({
    suppressWarnings(serialize(x, NULL))
    TRUE
  }, error = function(e) FALSE))
}

.plapMM_bool_option <- function(name, legacy = NULL, env = NULL, default = FALSE) {
  value <- .plapMM_option(name, legacy = legacy, default = default)
  if (length(env)) {
    for (nm in env) {
      e <- Sys.getenv(nm, "")
      if (nzchar(e)) {
        value <- e
        break
      }
    }
  }
  .plapMM_as_bool(value, default = default)
}

.plapMM_as_bool <- function(x, default = FALSE) {
  if (length(x) < 1L || is.null(x)) {
    return(isTRUE(default))
  }
  if (is.logical(x)) {
    return(isTRUE(x[1L]))
  }
  x <- tolower(as.character(x[1L]))
  if (x %in% c("1", "true", "t", "yes", "y", "on")) {
    return(TRUE)
  }
  if (x %in% c("0", "false", "f", "no", "n", "off")) {
    return(FALSE)
  }
  isTRUE(default)
}

.plapMM_attached_sig <- function(attached) {
  paste(attached, collapse = "\r")
}

.plapMM_setup_sig <- function(session) {
  session
}

.plapMM_option <- function(name, legacy = NULL, default = NULL) {
  value <- getOption(paste0("plapMM.", name), NULL)
  if (is.null(value) && !is.null(legacy)) {
    value <- getOption(legacy, NULL)
  }
  if (is.null(value)) {
    default
  } else {
    value
  }
}

plapMM_shutdown <- function(clear_cache = TRUE) {
  profiles <- names(.plapMM_state$profiles)
  for (profile in profiles) {
    try(mirai::daemons(0L, .compute = profile), silent = TRUE)
  }
  .plapMM_state$profiles <- list()
  if (isTRUE(clear_cache)) {
    .plapMM_cache_clear()
  }
  invisible(TRUE)
}
