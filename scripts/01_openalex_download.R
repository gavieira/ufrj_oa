library(httr2)
library(jsonlite)
library(tidyverse)
library(arrow)
source("config.R")

##### Helpers for the OpenAlex API #####

# Without an API key, OpenAlex only allows page-based paging (page = 1, 2, ...), which
# reaches the first 10,000 results of a query. Each query below (one year of articles and
# reviews) stays under this limit. An optional free API key (OPENALEX_API_KEY) can be set
# outside the repository; see config.R.

# endpoint: "works" (articles) or "sources" (journals and other venues)
openalex_get <- function(query, email, endpoint = "works") {
  if (nchar(openalex_api_key) > 0) query$api_key <- openalex_api_key
  request(paste0("https://api.openalex.org/", endpoint)) %>%
    req_headers("User-Agent" = paste0("mailto:", email)) %>%
    req_url_query(!!!query) %>%
    req_retry(max_tries = 5) %>%
    req_perform() %>%
    resp_body_string() %>%
    fromJSON(flatten = TRUE)
}

# All results of a query, page by page
fetch_all_pages <- function(query, email, label = "") {
  first <- openalex_get(c(query, list(`per-page` = 200, page = 1)), email)
  total <- first$meta$count
  if (total > 10000) stop("Query returns more than 10,000 results; split it further.")
  n_pages <- ceiling(total / 200)

  pages <- list(as.data.frame(first$results))
  if (n_pages > 1) {
    for (page in 2:n_pages) {
      message(paste("Fetching", label, "- page", page, "of", n_pages))
      pages[[page]] <- as.data.frame(openalex_get(c(query, list(`per-page` = 200, page = page)), email)$results)
    }
  }
  as_tibble(jsonlite::rbind_pages(pages))
}

year_filter <- function(institution_id, year) {
  paste0("authorships.institutions.lineage:", institution_id,
         ",publication_year:", year,
         ",type:article|review")
}

##### Function to retrieve works from the OpenAlex API #####

fetch_works_by_year <- function(institution_id, year, email) {
  fetch_all_pages(
    list(
      filter = year_filter(institution_id, year),
      select = "id,title,doi,publication_year,cited_by_count,counts_by_year,fwci,countries_distinct_count,institutions_distinct_count,language,locations_count,topics,type,open_access,primary_location"
    ),
    email, label = paste("works", year)
  )
}

##### Function to retrieve the number of authors of each work #####

# OpenAlex does not return the number of authors as a field, and list queries show at most
# 100 authorships per work. The authors_count filter, however, is exact (up to 5,000 authors).
# For each year we list the existing values of authors_count (group_by) and then retrieve
# the IDs of the works with each value. group_by returns at most 200 values per query, so
# works with up to 100 authors and with more than 100 authors are grouped separately.

fetch_author_counts_by_year <- function(institution_id, year, email) {
  base_filter <- year_filter(institution_id, year)

  author_values <- map(c("authors_count:<101", "authors_count:>100"), function(range) {
    page_data <- openalex_get(list(filter = paste0(base_filter, ",", range),
                                   group_by = "authors_count", `per-page` = 200), email)
    if (page_data$meta$groups_count > 200) stop("More than 200 author-count values in one query.")
    as.integer(page_data$group_by$key)
  }) %>%
    unlist()

  map_dfr(author_values, function(n_authors) {
    ids <- fetch_all_pages(
      list(filter = paste0(base_filter, ",authors_count:", n_authors), select = "id"),
      email, label = paste("author counts", year)
    )
    tibble(id = ids$id, authors_count = n_authors)
  })
}

##### Download and save the data, one file per year #####

if (!dir.exists(raw_dir)) dir.create(raw_dir, recursive = TRUE)

for (year in years_to_download) {

  # Number of authors, saved separately so the two downloads can be resumed independently
  counts_file <- file.path(raw_dir, paste0("openalex_ufrj_authors_", year, ".rds"))

  if (!file.exists(counts_file)) {
    message(paste("--- Downloading author counts - year:", year, "---"))
    tryCatch({
      saveRDS(fetch_author_counts_by_year(ufrj_id, year, contact_email), file = counts_file)
      message(paste("Saved to:", counts_file))
      Sys.sleep(1)
    }, error = function(e) {
      message(paste("Error downloading author counts for year", year, ":", e$message))
    })
  }

  file_name <- file.path(raw_dir, paste0("openalex_ufrj_", year, ".rds"))

  # Skip years already downloaded (useful if the connection drops)
  if (file.exists(file_name)) {
    message(paste("Skipping year", year, "- file already exists."))
    next
  }

  message(paste("--- Downloading UFRJ works - year:", year, "---"))

  tryCatch({
    year_data <- fetch_works_by_year(ufrj_id, year, contact_email)

    # .rds keeps R data types
    saveRDS(year_data, file = file_name)

    message(paste("Saved to:", file_name))

    # Short pause to be polite to the API
    Sys.sleep(1)

  }, error = function(e) {
    message(paste("Error downloading year", year, ":", e$message))
  })
}

##### Merge the yearly files into a single data frame #####

raw_files <- list.files(raw_dir, pattern = "^openalex_ufrj_\\d{4}\\.rds$", full.names = TRUE)

ufrj_raw <- raw_files %>%
  map(readRDS) %>%
  bind_rows()

message(paste("Total records merged:", nrow(ufrj_raw)))

# Add the number of authors (matched by OpenAlex ID)
author_counts <- list.files(raw_dir, pattern = "^openalex_ufrj_authors_\\d{4}\\.rds$", full.names = TRUE) %>%
  map(readRDS) %>%
  bind_rows() %>%
  distinct(id, .keep_all = TRUE)

ufrj_raw <- ufrj_raw %>%
  left_join(author_counts, by = "id")

message(paste("Records without author count:", sum(is.na(ufrj_raw$authors_count))))
glimpse(ufrj_raw)

##### Clean the data #####

ufrj_clean <- ufrj_raw %>%
  # Extract the scientific domains of each work's topics.
  # The column keeps the name used in the Zenodo deposit (dominios_nomes).
  mutate(
    dominios_nomes = map(topics, function(topic_df) {
      if (is.null(topic_df) || !is.data.frame(topic_df) || nrow(topic_df) == 0) {
        return(NA_character_)
      }
      # unique() keeps each domain only once per work
      topic_df %>%
        pull(domain.display_name) %>%
        unique()
    })
  ) %>%
  # Keep only the OA flag and status, and the journal (source) where the work was published
  rename(
    is_oa = open_access.is_oa,
    oa_status = open_access.oa_status,
    source_id = primary_location.source.id,
    source_name = primary_location.source.display_name
  ) %>%
  select(
    -starts_with("open_access."),
    -starts_with("primary_location."),
    -topics
  ) %>%
  # Keep only articles and reviews
  filter(
    type %in% c("article", "review")
  )

saveRDS(ufrj_clean, file = processed_data, compress = "xz")

ufrj_data <- readRDS(processed_data)

######## Files deposited on Zenodo (CSV and Parquet) ########

#### CSV

# Safe version of toJSON that returns NA on failure
safe_json <- possibly(function(x) {
  if (is.null(x) || (is.logical(x) && all(is.na(x))) || !is.data.frame(x) || nrow(x) == 0) {
    return(NA_character_)
  }
  as.character(toJSON(x))
}, otherwise = NA_character_)

ufrj_csv <- ufrj_data %>%
  mutate(
    # Yearly citation history serialized as JSON
    counts_by_year = map_chr(counts_by_year, safe_json),

    # Domains as a "; "-delimited string
    dominios_nomes = map_chr(dominios_nomes, ~ {
      val <- unlist(.x)
      if (is.null(val) || all(is.na(val)) || length(val) == 0) {
        return(NA_character_)
      }
      paste(unique(trimws(as.character(val))), collapse = "; ")
    })
  )

write.table(ufrj_csv, zenodo_csv,
            sep = ";",
            dec = ",",
            row.names = FALSE,
            quote = TRUE,
            qmethod = "double",
            fileEncoding = "UTF-8")

#### Parquet

# Give counts_by_year a consistent structure for Arrow
ufrj_parquet <- ufrj_data %>%
  mutate(
    counts_by_year = map(counts_by_year, ~ {
      if (is.null(.x) || !is.data.frame(.x) || nrow(.x) == 0) {
        return(data.frame(year = integer(), cited_by_count = integer()))
      }
      as.data.frame(.x) %>% select(year, cited_by_count)
    })
  )

write_parquet(ufrj_parquet, zenodo_parquet)

######## Journal (source) metadata ########

# Characteristics of the venues where the works were published, kept in a separate table
# (one row per source, linked to the works by source_id). They are not used in the analyses
# yet; they describe the journal's circuit, e.g. its country.
#
# The work records do not include these fields, so they are retrieved from OpenAlex's
# sources endpoint, 100 sources per request (the maximum number of IDs per filter).
# Running this script again with data/raw/ in place does not download the works again
# (existing years are skipped); only this table is retrieved anew.
#
# Notes for later use:
# - country_code is the country OpenAlex associates with the source, usually that of its
#   publisher, which is not always the country of the journal's community.
# - Some works point to a repository rather than a journal (type == "repository").
# - The table reflects the sources as registered on the day it is downloaded.

source_ids <- ufrj_data %>%
  filter(!is.na(source_id)) %>%
  distinct(source_id) %>%
  pull(source_id) %>%
  basename()  # "https://openalex.org/S123" -> "S123"

message(paste("Retrieving metadata for", length(source_ids), "sources"))

ufrj_sources <- split(source_ids, ceiling(seq_along(source_ids) / 100)) %>%
  imap_dfr(function(batch, i) {
    message(paste("Fetching sources - batch", i))
    page_data <- openalex_get(
      list(
        filter = paste0("openalex_id:", paste(batch, collapse = "|")),
        select = "id,display_name,type,country_code,host_organization_name,is_core,is_in_doaj",
        `per-page` = 100
      ),
      contact_email,
      endpoint = "sources"
    )
    as_tibble(page_data$results)
  }) %>%
  rename(source_id = id, source_name = display_name, source_type = type)

# Sources that OpenAlex no longer returns (e.g. merged records) are reported, not dropped silently
message(paste("Sources without metadata:", length(source_ids) - nrow(ufrj_sources)))

saveRDS(ufrj_sources, file = sources_data, compress = "xz")

# Files deposited on Zenodo, alongside the works files
write.table(ufrj_sources, sources_csv,
            sep = ";",
            dec = ",",
            row.names = FALSE,
            quote = TRUE,
            qmethod = "double",
            fileEncoding = "UTF-8")

write_parquet(ufrj_sources, sources_parquet)
