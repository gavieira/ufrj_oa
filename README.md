# ufrj_oa

Open access (OA) and citation impact at the Federal University of Rio de Janeiro (UFRJ), based on OpenAlex data.

This repository contains the code for the research article submitted to the *Journal of Scientometric Research* (JSciRes). The article examines how UFRJ's OA output, broken down by route (diamond, gold, hybrid, green, bronze), relates to field-normalized citation impact (FWCI) once publication language, collaboration, team size, domain and document type are taken into account.

## Data

All analyses use a dataset extracted from the OpenAlex API on 1 December 2026 and deposited on Zenodo: <https://zenodo.org/records/18883350> [link to the new version of the deposit — to update]. The first version of the deposit (4 March 2026) was used in a preliminary conference abstract.

The deposit has two tables:

- **Works** (`ufrj_data_zenodo.csv`, `ufrj_data_completo.parquet`): one row per journal article or review with at least one UFRJ affiliation, including OA status, FWCI, language, number of authors and the source (journal) where it was published.
- **Sources** (`ufrj_sources_zenodo.csv`, `ufrj_sources.parquet`): one row per source, with its type (journal, repository, …), country, publisher and indexing flags. It is linked to the works by `source_id` and is not yet used in the analyses.

The data are not stored in this repository. To reproduce the analyses, download these files from Zenodo into a `data/` folder, or run `scripts/01_openalex_download.R` to retrieve the data again from OpenAlex. OpenAlex updates its records continuously, so a new download will not exactly reproduce the deposited dataset.

`01_openalex_download.R` keeps one raw file per year in `data/raw/` and skips years that are already there. Running it again with `data/raw/` in place rebuilds the works tables from the same raw files and only retrieves the sources table anew; deleting `data/raw/` makes it download everything again.

## Structure

| Path | Content |
|---|---|
| `config.R` | Settings shared by all scripts (years, UFRJ's OpenAlex ID, folders, file names) |
| `scripts/01_openalex_download.R` | Downloads the data from OpenAlex, cleans it and writes the files deposited on Zenodo |
| `scripts/02_models.R` | Regression models (Models A, B and C) on works in journals with a DOI, robustness checks by language, a complementary analysis by journal circuit (OpenAlex core list, identified by CWTS), a sensitivity analysis on all works, descriptive statistics by route and language, and access route by collaboration type (Table S4); writes `results/` |
| `scripts/03_figures.R` | Figures 2 to 6 of the article; writes `figures/` |
| `scripts/04_conceptual_diagram.R` | Figure 1 of the article (conceptual framework); writes `figures/` |
| `results/` | Model coefficients, fit statistics, robustness checks by language and by circuit, the overlap between circuit, access route and language, descriptive statistics by access route and language (Table 1), team size, collaboration and language by access route in the model sample, and access route by collaboration type (Table S4) (CSV) |
| `figures/` | Article figures (PNG, 300 dpi) |

Run the scripts from the repository root (for example, by opening `ufrj_oa.Rproj` in RStudio).

`01_openalex_download.R` reads the contact email for the OpenAlex API from the `OPENALEX_EMAIL` environment variable. Set it outside the repository, for example in `~/.Renviron`:

```
OPENALEX_EMAIL=you@example.org
```

An OpenAlex API key is not required: the script pages through results with `page=`, which works without a key for queries of up to 10,000 results (each query covers one year of articles and reviews). If you have a free key, you can set it in the same way (`OPENALEX_API_KEY=...`).

The number of authors of each work is retrieved with OpenAlex's `authors_count` filter, which is exact up to 5,000 authors, because list queries return at most 100 authorships per work.

## R packages

`tidyverse`, `httr2`, `jsonlite`, `arrow`, `sandwich`, `lmtest` and `scales`.

## Versions

- `ebbc-2026`: code used in the expanded abstract presented at EBBC 2026, which preceded this article (Portuguese figures in `scripts/02_plots.R`).
- `jscires-2026`: code used in the article submitted to the *Journal of Scientometric Research* (to be tagged at submission).
