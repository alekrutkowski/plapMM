\name{plapply}
\alias{plapply}
\alias{plapplyLB}
\title{Parallel lapply replacements}
\usage{
plapply(X, FUN, ...)

plapplyLB(X, FUN, ...)
}
\arguments{
\item{X}{a vector, list, expression, or other object accepted by \code{base::lapply()}.}
\item{FUN}{the function to be applied to each element of \code{X}.}
\item{...}{optional arguments passed to \code{FUN}.}
}
\value{
A list of the same length and names as \code{X}. Results are returned in input order for both functions.
}
\description{
\code{plapply()} and \code{plapplyLB()} are intended as drop-in replacements for \code{base::lapply()} that evaluate work in parallel using local \pkg{mirai} daemon processes. Large supported inputs and automatically detected globals are prepared for compact shared-memory transfer with \pkg{mori} when possible.
}
\details{
\code{plapply()} uses a static chunking strategy suited to similar-duration tasks. \code{plapplyLB()} uses dispatcher-backed load-balanced scheduling and is better suited to heterogeneous task durations. Both functions preserve input order in the returned list.

The package automatically inspects the supplied function for globals, captures referenced objects from the function environment, and mirrors the caller session on workers. Attached packages are loaded in the caller's search-path order. Loaded namespaces, \code{.libPaths()}, serializable/settable \code{options()}, environment variables, and working directory are synchronized before jobs run. Options and environment variables are applied one-by-one, so one problematic setting does not prevent the rest from being mirrored. This also applies to package, option, and environment changes made after daemons have already started.

Supported large atomic vectors, lists, and data frames are shared through \code{mori::share()} when their size is at least \code{getOption("plapMM.share_min_bytes", 33554432)} bytes. Set this option to \code{0} to force sharing of all supported objects, or to \code{Inf} to disable automatic sharing. The default is 32 MiB. Shared wrappers are cached by object identity across calls when \code{getOption("plapMM.cache_shared", TRUE)} is true; \code{getOption("plapMM.cache_max_entries", 64)} controls the cache size.

The number of workers is controlled by \code{getOption("plapMM.workers")} or the \code{PLAPMM_WORKERS} environment variable. If neither is set, the package uses one fewer than the detected number of logical processors. \code{plapplyLB()} uses \code{getOption("plapMM.lb_chunks_per_worker", 4)} chunks per worker by default.

Session synchronization can be disabled selectively with \code{options(plapMM.sync_loaded_namespaces = FALSE)}, \code{options(plapMM.sync_options = FALSE)}, \code{options(plapMM.sync_envvars = FALSE)}, or \code{options(plapMM.sync_working_directory = FALSE)}. By default, settings that cannot be applied on a worker are skipped; use \code{options(plapMM.strict_option_sync = TRUE)} or \code{options(plapMM.strict_envvar_sync = TRUE)} to turn such cases into errors. For compatibility with the earlier prototype, legacy \code{plap.*} options and \code{PLAP_*} environment variables are also recognized where practical.

Side effects performed inside workers, such as changing options or environment variables inside \code{FUN}, do not propagate back to the caller because workers are separate R processes.
}
\examples{
\dontrun{
options(plapMM.workers = 4)
plapply(1:10, sqrt)
plapplyLB(1:10, function(i) { Sys.sleep(runif(1)); i^2 })
}
}
\keyword{parallel}
