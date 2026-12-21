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
  unique_ips_path = file.path(data_dir, source_month, "cz_stats_unique_ips.RDS"),
  desk_path = file.path(data_dir, source_month, "titel-genre koppeling.txt")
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

# Gebruik per maand dezelfde koppeling als in het werkblad genres_en_redacties.
normalize_title <- function(x) {
  x |>
    str_replace_all("&amp;", "&") |>
    str_squish() |>
    str_to_lower()
}

titles_by_desk <- map2(
  files$desk_path,
  files$source_month,
  \(path, month) {
    if (file.exists(path)) {
      koppeling <- read_tsv(
        path,
        col_types = cols(.default = col_character()),
        show_col_types = FALSE
      )
    } else {
      # Gebruik het Excel-rapport als het oorspronkelijke koppelbestand ontbreekt.
      reports <- list.files(
        file.path(dirname(path), "reports"),
        pattern = "^cz_stats_merged.*[.]xlsx$",
        full.names = TRUE
      )

      if (length(reports) != 1L) {
        stop(
          "Geen titel-redactiekoppeling of precies één Excel-rapport voor ",
          month, ": ", path, call. = FALSE
        )
      }

      koppeling <- openxlsx::read.xlsx(reports[[1]], sheet = "genres_en_redacties")
    }

    if (!all(c("titel", "redactie") %in% names(koppeling))) {
      stop("Verwacht kolommen titel en redactie in: ", path, call. = FALSE)
    }

    koppeling |>
      transmute(
        source_month = month,
        title_key = normalize_title(titel),
        redactie = str_squish(redactie)
      ) |>
      filter(!is.na(title_key), title_key != "",
             !is.na(redactie), redactie != "")
  }
) |>
  list_rbind() |>
  distinct()

# Aanvullende koppelingen voor titels die in een maand niet gekoppeld zijn.
extra_titles_by_desk <- tribble(
  ~titel,                              ~redactie,
  "Concertzender 40 jaar",              "KLASSIEK",
  "Live Forms",                         "CROSSLINKS",
  "Schatgraven",                        "KLASSIEK",
  "Miles & Coltrane at 100: Specials",  "JAZZ",
  "Holland Pop Festival 1970",          "CROSSLINKS"
) |>
  transmute(title_key = normalize_title(titel), redactie)

titles_by_desk <- bind_rows(
  titles_by_desk,
  tibble(source_month = files$source_month) |>
    cross_join(extra_titles_by_desk) |>
    anti_join(titles_by_desk, by = c("source_month", "title_key"))
) |>
  distinct()

# Een titel kan aan meerdere redacties gekoppeld zijn.
# Iedere redactie krijgt het volledige cijfer; dubbele koppelingen tellen niet mee.
quarter_for_month <- function(source_month) {
  month_date <- ym(source_month)
  paste0(year(month_date), "-Q", quarter(month_date))
}

quarters <- files |>
  transmute(kwartaal = quarter_for_month(source_month)) |>
  count(kwartaal, name = "maanden")

# Themakanalen hebben geen programmatitel; koppel de bron aan redacties.
theme_channels_by_desk <- tribble(
  ~stream,                      ~redactie,
  "themakanaal_bach",             "OUD",
  "themakanaal_barok",            "OUD",
  "themakanaal_chanson",          "CROSSLINKS",
  "themakanaal_chanson",          "RAAKVLAKKEN",
  "themakanaal_film",             "RAAKVLAKKEN",
  "themakanaal_gehoorde_stilte",  "CROSSLINKS",
  "themakanaal_gregoriaans",      "OUD",
  "themakanaal_hardbop",          "JAZZ",
  "themakanaal_hedendaags",       "HEDENDAAGS",
  "themakanaal_jazz",             "JAZZ",
  "themakanaal_jazznotjazz",      "JAZZ",
  "themakanaal_klassiek",         "KLASSIEK",
  "themakanaal_orientexpress",    "WERELD",
  "themakanaal_oude_muziek",      "OUD",
  "themakanaal_wereldmuziek",     "WERELD",
  "overige_themakanalen",         "Niet gekoppeld"
) |>
  distinct()

# De generieke waarde on_demand is geen programmatitel.
cz_stats_for_desk <- cz_stats_monthly |>
  mutate(title_key = normalize_title(pgm_title)) |>
  filter(!title_key %in% "on_demand")

# Koppel gewone programmatitels per maand; koppel themakanalen via de bron.
cz_stats_by_desk <- bind_rows(
  cz_stats_for_desk |>
    filter(!title_key %in% "themakanaal") |>
    left_join(
      titles_by_desk,
      by = c("source_month", "title_key"),
      relationship = "many-to-many",
      na_matches = "never"
    ),
  cz_stats_for_desk |>
    filter(title_key == "themakanaal") |>
    left_join(
      theme_channels_by_desk,
      by = "stream",
      relationship = "many-to-many",
      na_matches = "never"
    )
) |>
  # World of Jazz mag niet aan KLASSIEK of OUD worden gekoppeld.
  mutate(
    redactie = if_else(
      str_starts(coalesce(stream, ""), "woj_") &
        redactie %in% c("KLASSIEK", "OUD"),
      NA_character_,
      redactie
    )
  ) |>
  # Behoud alleen een ontbrekende koppeling als er geen geldige overblijft.
  filter(
    !is.na(redactie) | all(is.na(redactie)),
    .by = c(source_month, pgm_title, stream)
  ) |>
  distinct() |>
  mutate(kwartaal = quarter_for_month(source_month))

# Toon titels en themakanalen zonder koppeling, zodat ze niet ongemerkt verdwijnen.
unmapped_titles <- cz_stats_by_desk |>
  filter(is.na(redactie)) |>
  distinct(source_month, pgm_title, stream) |>
  arrange(source_month, pgm_title, stream)

if (nrow(unmapped_titles) > 0) {
  message("Titels of themakanalen zonder redactie (per maand):")
  print(unmapped_titles, n = Inf)
}

# OnDemand telt alleen mee voor luisteraars. Uren worden over bronnen opgeteld.
sum_hours <- function(x, stream) {
  x <- x[!stream %in% c("cz_on_demand", "woj_on_demand")]
  if (length(x) == 0L) NA_real_ else sum_complete(x)
}

summarise_quarterly <- function(data, group_cols) {
  data |>
    mutate(redactie = coalesce(redactie, "Niet gekoppeld")) |>
    summarise(
      unique_ips_sum = sum_complete(unique_ips_sum),
      bc_hours = sum_hours(bc_hours, stream),
      tot_hours = sum_hours(tot_hours, stream),
      .by = all_of(group_cols)
    ) |>
    left_join(quarters, by = "kwartaal", relationship = "many-to-one") |>
    select(kwartaal, redactie, any_of("stream"), maanden,
           unique_ips_sum, bc_hours, tot_hours) |>
    arrange(desc(kwartaal), redactie)
}

cz_stats_quarterly <- summarise_quarterly(
  cz_stats_by_desk,
  c("kwartaal", "redactie")
)

cz_stats_quarterly_by_stream <- summarise_quarterly(
  cz_stats_by_desk,
  c("kwartaal", "redactie", "stream")
) |>
  arrange(desc(kwartaal), redactie, stream)

# Deze bestanden worden door luistercijfers.qmd ingelezen.
saveRDS(
  cz_stats_monthly,
  file.path(data_dir, "cz_stats_monthly.RDS")
)

saveRDS(
  cz_stats_unique_ips_monthly,
  file.path(data_dir, "cz_stats_unique_ips_monthly.RDS")
)

saveRDS(
  cz_stats_quarterly,
  file.path(data_dir, "cz_stats_quarterly.RDS")
)

saveRDS(
  cz_stats_quarterly_by_stream,
  file.path(data_dir, "cz_stats_quarterly_by_stream.RDS")
)

cz_stats_monthly |>
  print(n = 20)

cz_stats_quarterly |>
  print(n = Inf)
