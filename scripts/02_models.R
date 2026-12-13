source("config.R")
library(tidyverse)
library(sandwich)
library(lmtest)

# Regression models of the association between OA route and citation impact (FWCI),
# with and without controls for language, collaboration, team size, domain, document type and year.
# Heteroscedasticity-robust (HC1) standard errors.

ufrj_data <- readRDS(processed_data)
ufrj_sources <- readRDS(sources_data)

# All works with FWCI published up to 2023 (years with a very short citation window are dropped)
model_data_all <- ufrj_data %>%
  filter(!is.na(fwci), publication_year <= 2023) %>%
  left_join(select(ufrj_sources, source_id, source_type), by = "source_id") %>%
  mutate(
    # Domain of the first listed topic
    domain = map_chr(dominios_nomes, ~ {
      val <- unlist(.x)
      if (length(val) == 0 || is.na(val[1])) NA_character_ else val[1]
    }),
    collaboration = case_when(
      countries_distinct_count > 1 ~ "international",
      institutions_distinct_count > 1 ~ "national",
      TRUE ~ "ufrj_only"
    ),
    oa_status = relevel(factor(oa_status), ref = "closed"),
    collaboration = relevel(factor(collaboration), ref = "ufrj_only"),
    english = as.integer(language %in% "en"),
    zero_fwci = as.integer(fwci == 0),
    log_fwci = log1p(fwci),
    log_authors = log1p(authors_count)  # team size; highly skewed, hence the log
  ) %>%
  filter(!is.na(domain))

# Main sample: works published in journals and with a DOI. OA status and citation links are less
# reliable for works without a DOI, and the OpenAlex "article" type also includes proceedings and
# repository records. Results for all works are kept as a sensitivity analysis.
model_data <- model_data_all %>%
  filter(source_type %in% "journal", !is.na(doi))

controls <- "oa_status + collaboration + log_authors + domain + type + english + factor(publication_year)"

# Model A: OA route and year only (raw association)
model_a <- lm(log_fwci ~ oa_status + factor(publication_year), data = model_data)

# Model B: with controls, log(1 + FWCI)
model_b <- lm(as.formula(paste("log_fwci ~", controls)), data = model_data)

# Model C: with controls, probability that FWCI = 0 (logit)
model_c <- glm(as.formula(paste("zero_fwci ~", controls)), data = model_data, family = binomial)

# Sensitivity analysis: Models A and B on all works (including works without a DOI or outside journals)
model_a_all <- lm(log_fwci ~ oa_status + factor(publication_year), data = model_data_all)
model_b_all <- lm(as.formula(paste("log_fwci ~", controls)), data = model_data_all)

# Coefficients with robust standard errors (year fixed effects and intercept omitted)
robust_coefs <- function(model, name) {
  ct <- coeftest(model, vcov. = vcovHC(model, type = "HC1"))
  tibble(
    model = name,
    term = rownames(ct),
    estimate = ct[, 1],
    std_error = ct[, 2],
    p_value = ct[, 4]
  ) %>%
    filter(!str_detect(term, "publication_year|Intercept"))
}

model_coefficients <- bind_rows(
  robust_coefs(model_a, "A"),
  robust_coefs(model_b, "B"),
  robust_coefs(model_c, "C"),
  robust_coefs(model_a_all, "A_all_works"),
  robust_coefs(model_b_all, "B_all_works")
)

model_fit <- tibble(
  model = c("A", "B", "C", "A_all_works", "B_all_works"),
  n = c(nobs(model_a), nobs(model_b), nobs(model_c), nobs(model_a_all), nobs(model_b_all)),
  adj_r2 = c(summary(model_a)$adj.r.squared, summary(model_b)$adj.r.squared, NA,
             summary(model_a_all)$adj.r.squared, summary(model_b_all)$adj.r.squared),
  mcfadden_pseudo_r2 = c(NA, NA, 1 - model_c$deviance / model_c$null.deviance, NA, NA)
)

print(model_coefficients, n = Inf)
print(model_fit)

if (!dir.exists(results_dir)) dir.create(results_dir)
write_csv(model_coefficients, file.path(results_dir, "model_coefficients.csv"))
write_csv(model_fit, file.path(results_dir, "model_fit.csv"))

#### Robustness checks by language ####

# R1: Model B for English-language articles only
model_b_en <- lm(log_fwci ~ oa_status + collaboration + log_authors + domain + type + factor(publication_year),
                 data = filter(model_data, english == 1))

# R2: Model B for Portuguese-language articles only
model_b_pt <- lm(log_fwci ~ oa_status + collaboration + log_authors + domain + type + factor(publication_year),
                 data = filter(model_data, language %in% "pt"))

# Same refits on all works (sensitivity analysis)
model_b_en_all <- update(model_b_en, data = filter(model_data_all, english == 1))
model_b_pt_all <- update(model_b_pt, data = filter(model_data_all, language %in% "pt"))

refit_coefs <- function(fit, name) {
  n_obs <- nobs(fit)
  robust_coefs(fit, name) %>% filter(str_detect(term, "oa_status")) %>% mutate(n = n_obs)
}

robustness <- bind_rows(
  refit_coefs(model_b_en, "B_english"),
  refit_coefs(model_b_pt, "B_portuguese"),
  refit_coefs(model_b_en_all, "B_english_all_works"),
  refit_coefs(model_b_pt_all, "B_portuguese_all_works")
)

print(robustness, n = Inf)
write_csv(robustness, file.path(results_dir, "robustness_by_language.csv"))

# Team size, collaboration and language by access route in the main sample. Helps explain why
# coefficients change between Models A and B (e.g. hybrid OA: larger teams, more international
# collaboration, but less often in English than closed access).
team_by_route <- model_data %>%
  group_by(oa_status) %>%
  summarise(
    articles = n(),
    median_authors = median(authors_count),
    share_international = mean(collaboration == "international"),
    share_english = mean(english),
    .groups = "drop"
  )

print(team_by_route)
write_csv(team_by_route, file.path(results_dir, "team_by_route.csv"))

#### Complementary analysis: the journal's circuit ####

# The journal's circuit (international vs national/regional) is measured with the OpenAlex core
# list (is_core in OpenAlex): core sources identified by CWTS with a methodology that adapts to
# OpenAlex the one developed for Web of Science (Van Eck & Waltman, 2026). It is the list used in
# the Leiden Ranking Open Edition and is not identical to the Web of Science-based CWTS core.
# Core status is a property of the journal and is not used in the main models:
# - the list is built partly on language (only English-language works are used to assess
#   sources), so circuit and language are related by construction;
# - it is a single 2026 list, applied here to all publication years.
# Only works in the main sample (journals, with a DOI) whose journal has known core status are included.

circuit_data <- model_data %>%
  left_join(select(ufrj_sources, source_id, is_core), by = "source_id") %>%
  filter(!is.na(is_core)) %>%
  mutate(
    circuit = if_else(is_core, "core", "non_core"),
    language_group = case_when(
      language %in% "en" ~ "English",
      language %in% "pt" ~ "Portuguese",
      TRUE ~ "other"
    )
  )

# Overlap between circuit, access route and language (number of articles)
circuit_overlap <- bind_rows(
  circuit_data %>% count(circuit, category = as.character(oa_status)) %>% mutate(variable = "access route"),
  circuit_data %>% count(circuit, category = language_group) %>% mutate(variable = "language")
) %>%
  pivot_wider(names_from = circuit, values_from = n, values_fill = 0) %>%
  relocate(variable)

print(circuit_overlap, n = Inf)
write_csv(circuit_overlap, file.path(results_dir, "circuit_overlap.csv"))

# Model B fitted separately within each circuit, and with core status added as a control
model_b_core     <- lm(as.formula(paste("log_fwci ~", controls)), data = filter(circuit_data, is_core))
model_b_non_core <- lm(as.formula(paste("log_fwci ~", controls)), data = filter(circuit_data, !is_core))
model_b_circuit  <- lm(as.formula(paste("log_fwci ~", controls, "+ is_core")), data = circuit_data)

robustness_circuit <- bind_rows(
  robust_coefs(model_b_core, "B_core") %>% mutate(n = nobs(model_b_core)),
  robust_coefs(model_b_non_core, "B_non_core") %>% mutate(n = nobs(model_b_non_core)),
  robust_coefs(model_b_circuit, "B_plus_core") %>% mutate(n = nobs(model_b_circuit))
) %>%
  filter(str_detect(term, "oa_status|english|is_core"))

print(robustness_circuit, n = Inf)
write_csv(robustness_circuit, file.path(results_dir, "robustness_by_circuit.csv"))

# Descriptive statistics by access route (Table 1) and, within each route, by language.
# All works from 2001–2025; FWCI statistics exclude the works without FWCI.
descriptive_data <- ufrj_data %>%
  mutate(language_group = case_when(
    language %in% "pt" ~ "Portuguese",
    language %in% "en" ~ "English",
    TRUE ~ "Other or missing"
  ))

descriptive_by_route <- descriptive_data %>%
  group_by(oa_status) %>%
  summarise(
    articles = n(),
    with_fwci = sum(!is.na(fwci)),
    median_fwci = median(fwci, na.rm = TRUE),
    share_uncited = mean(fwci[!is.na(fwci)] == 0),
    share_portuguese = mean(language_group == "Portuguese")
  ) %>%
  arrange(median_fwci)

descriptive_by_route_language <- descriptive_data %>%
  group_by(oa_status, language_group) %>%
  summarise(
    articles = n(),
    with_fwci = sum(!is.na(fwci)),
    median_fwci = median(fwci, na.rm = TRUE),
    share_uncited = mean(fwci[!is.na(fwci)] == 0),
    .groups = "drop"
  )

print(descriptive_by_route)
print(descriptive_by_route_language, n = Inf)
write_csv(descriptive_by_route, file.path(results_dir, "descriptive_by_route.csv"))
write_csv(descriptive_by_route_language, file.path(results_dir, "descriptive_by_route_language.csv"))

# Access route by collaboration type (Table S4).
# All works from 2001–2025; same collaboration definition as in the models.
collaboration_by_route <- ufrj_data %>%
  mutate(collaboration = case_when(
    countries_distinct_count > 1 ~ "international",
    institutions_distinct_count > 1 ~ "national",
    TRUE ~ "ufrj_only"
  )) %>%
  count(collaboration, oa_status) %>%
  group_by(collaboration) %>%
  mutate(
    articles = sum(n),
    share_oa = sum(n[oa_status != "closed"]) / articles,
    share = n / articles
  ) %>%
  ungroup() %>%
  select(collaboration, articles, share_oa, oa_status, share) %>%
  pivot_wider(names_from = oa_status, values_from = share, names_prefix = "share_") %>%
  arrange(factor(collaboration, levels = c("ufrj_only", "national", "international")))

print(collaboration_by_route)
write_csv(collaboration_by_route, file.path(results_dir, "collaboration_by_route.csv"))
