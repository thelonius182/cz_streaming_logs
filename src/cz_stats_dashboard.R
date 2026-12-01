pacman::p_load(tidyverse, lubridate)

data_dir <- path.expand("~/Documents/cz_stats_data")

# Selecteer de laatste 12 afgesloten kalendermaanden.
current_month <- floor_date(Sys.Date(), unit = "month")

month_starts <- seq.Date(
  from = current_month %m-% months(12),
  by = "month",
  length.out = 12
)

files <- tibble(
  source_month = format(month_starts, "%Y-%m"),
  path = file.path(data_dir, source_month, "cz_stats_merged.RDS"),
  unique_ips_path = file.path(data_dir, source_month, "cz_stats_unique_ips.RDS")
)

# Stop als een maandbestand ontbreekt.
missing_files <- c(files$path, files$unique_ips_path)
missing_files <- missing_files[!file.exists(missing_files)]

if (length(missing_files) > 0) {
  stop(
    "Ontbrekende bestanden:\n",
    paste(missing_files, collapse = "\n"),
    call. = FALSE
  )
}

# Lees de maandbestanden in en bewaar de herkomst.
cz_stats_12m <- map2(
  files$path,
  files$source_month,
  \(path, month) readRDS(path) |>
    mutate(
      stream = as.character(stream),
      source_month = month
    )
) |>
  list_rbind()

# Exact maandbereik over alle bronnen samen, zoals geschreven door cz_stats_master.R.
# Deze totalen zijn niet uit te splitsen naar programma of bron.
cz_stats_unique_ips_monthly <- map2(
  files$unique_ips_path,
  files$source_month,
  \(path, month) {
    maandcijfers <- readRDS(path)

    if (!is.data.frame(maandcijfers) || nrow(maandcijfers) != 1L ||
        !"unique_ips" %in% names(maandcijfers)) {
      stop("Verwacht één rij met unique_ips in: ", path, call. = FALSE)
    }

    aantal <- maandcijfers[["unique_ips"]]
    if (!is.numeric(aantal) || length(aantal) != 1L ||
        is.na(aantal) || !is.finite(aantal) ||
        aantal < 0 || aantal != floor(aantal)) {
      stop("Ongeldig maandtotaal unique_ips in: ", path, call. = FALSE)
    }

    tibble(source_month = month, unique_ips = aantal)
  }
) |>
  list_rbind()

# Controleer de meetperiode en ontbrekende waarden per bestand.
cz_stats_12m |>
  summarise(
    rows = n(),
    first_bc = min(bc_from, na.rm = TRUE),
    last_bc = max(bc_from, na.rm = TRUE),
    missing_bc_hours = sum(is.na(bc_hours)),
    missing_tot_hours = sum(is.na(tot_hours)),
    .by = source_month
  ) |>
  arrange(source_month) |>
  print(n = Inf)

# Een onvolledig bekende som blijft onbekend.
sum_complete <- function(x) {
  if (anyNA(x)) NA_real_ else sum(x)
}

# Aggregeer per maand, programma en bron.
# Voor OnDemand blijven uitzenduren en luisteruren buiten beschouwing.
# unique_ips_sum is een som van de aangeleverde cijfers, geen ontdubbeld bereik.
cz_stats_monthly <- cz_stats_12m |>
  summarise(
    unique_ips_sum = sum_complete(unique_ips),
    bc_hours = if (first(stream) == "cz_on_demand") {
      NA_real_
    } else {
      sum_complete(bc_hours)
    },
    tot_hours = if (first(stream) == "cz_on_demand") {
      NA_real_
    } else {
      sum_complete(tot_hours)
    },
    .by = c(source_month, pgm_title, stream)
  ) |>
  arrange(source_month, pgm_title, stream)

# Dit bestand wordt door luistercijfers.qmd ingelezen.
saveRDS(
  cz_stats_monthly,
  file.path(data_dir, "cz_stats_monthly.RDS")
)

saveRDS(
  cz_stats_unique_ips_monthly,
  file.path(data_dir, "cz_stats_unique_ips_monthly.RDS")
)

cz_stats_monthly |>
  print(n = 20)
