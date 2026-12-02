# Open access and citation impact at the Federal University of Rio de Janeiro (UFRJ): OpenAlex data, 2001–2025

**Version 2** — data extracted from the OpenAlex API on [YYYY-MM-DD — to fill in].

This dataset contains the journal articles and reviews published between 2001 and 2025 with at least one author affiliated with the Federal University of Rio de Janeiro (UFRJ), retrieved from [OpenAlex](https://openalex.org), together with metadata on the sources (journals and other venues) in which they were published. It supports the research article *[title — to fill in after acceptance]*.

The code that retrieves, cleans and analyses the data is available at <https://github.com/gavieira/ufrj_oa>.

## Versions

- **Version 1** (data extracted on 4 March 2026): used in a preliminary conference abstract. Works table only.
- **Version 2** (this version): used in the research article. Adds the number of authors and the source of each work, and a separate table of sources.

OpenAlex updates its records continuously. Between the two versions, the open access status, the Field-Weighted Citation Impact (FWCI) and the identifiers of many works changed, so the two versions are not directly comparable.

## Files

| File | Content |
|---|---|
| `ufrj_data_zenodo.csv` | Works table (126,512 rows), CSV |
| `ufrj_data_completo.parquet` | Works table, Parquet |
| `ufrj_sources_zenodo.csv` | Sources table (14,299 rows), CSV |
| `ufrj_sources.parquet` | Sources table, Parquet |

The CSV and Parquet files contain the same data. The two tables are linked by `source_id`.

**CSV format:** fields separated by semicolons (`;`), decimal comma (`,`), text in double quotes, UTF-8 encoding. In the works table, `counts_by_year` is stored as a JSON string and `dominios_nomes` as a `; `-separated list. In the Parquet files, these two columns keep their nested structure.

## Works table

One row per journal article or review.

| Column | Type | Description |
|---|---|---|
| `id` | text | OpenAlex work ID (URL) |
| `title` | text | Title (missing for 25 works) |
| `doi` | text | DOI (URL; missing for 13,014 works) |
| `publication_year` | integer | Publication year (2001–2025) |
| `cited_by_count` | integer | Total citations received, according to OpenAlex |
| `counts_by_year` | list / JSON | Citations received per year (`year`, `cited_by_count`) |
| `fwci` | number | Field-Weighted Citation Impact computed by OpenAlex: citations received divided by those expected for works of the same type, year and subfield (1 = world average). Missing for 244 works |
| `countries_distinct_count` | integer | Number of distinct countries among the authors' affiliations |
| `institutions_distinct_count` | integer | Number of distinct institutions among the authors' affiliations |
| `language` | text | Language detected by OpenAlex from the title and abstract (ISO 639-1 code; missing for 9 works) |
| `locations_count` | integer | Number of locations (publisher site, repositories, etc.) where the work is available |
| `type` | text | `article` or `review` |
| `is_oa` | logical | Whether the work is open access, according to OpenAlex |
| `oa_status` | text | Open access status: `diamond`, `gold`, `hybrid`, `green`, `bronze` or `closed` |
| `source_id` | text | OpenAlex ID (URL) of the work's primary source; links to the sources table (missing for 1,647 works) |
| `source_name` | text | Name of the primary source |
| `authors_count` | integer | Number of authors (exact up to 5,000) |
| `dominios_nomes` | list / text | Domains (Health, Life, Physical or Social Sciences) of the work's topics; listed in the order of the topics in OpenAlex, so the first one is the domain of the highest-ranked topic (missing for 244 works) |

## Sources table

One row per source in which at least one work was published.

| Column | Type | Description |
|---|---|---|
| `source_id` | text | OpenAlex source ID (URL) |
| `source_name` | text | Source name |
| `source_type` | text | Source type in OpenAlex: `journal`, `repository`, `conference`, `book series` or `ebook platform` |
| `country_code` | text | The source's home country (ISO 3166-1 alpha-2), typically that of its publisher, according to OpenAlex (missing for 774 sources) |
| `host_organization_name` | text | Publisher or host organization (missing for 1,400 sources) |
| `is_core` | logical | Whether the source is a core source in OpenAlex (see below) |
| `is_in_doaj` | logical | Whether the source is indexed in the Directory of Open Access Journals |

**About `is_core`.** This flag marks the sources identified as core sources in OpenAlex by the Centre for Science and Technology Studies (CWTS), Leiden University, with a methodology that adapts to OpenAlex the one developed for Web of Science. It is the list used in the Leiden Ranking Open Edition (2026 edition, based on the OpenAlex snapshot of 31 August 2026) and is **not** the same as the Web of Science-based CWTS core. Core sources are international scientific journals in fields suitable for citation analysis; a source's international focus is assessed only from its English-language works. See Van Eck, N. J., & Waltman, L. (2026). *A methodology for identifying core sources and core publications in OpenAlex* [Report]. Zenodo. <https://doi.org/10.5281/zenodo.23889554>. The same list is applied here to all publication years.

## How the data were retrieved

- **Works:** OpenAlex API, `works` endpoint, filter `authorships.institutions.lineage:I122140584` (UFRJ and its affiliated units), one query per publication year, restricted to the types `article` and `review`. Results were retrieved with page-based paging.
- **Number of authors:** list queries return at most 100 authorships per work, so the number of authors was obtained with the `authors_count` filter, which is exact up to 5,000 authors: for each year, the existing values were listed (`group_by=authors_count`) and the works with each value were retrieved.
- **Sources:** OpenAlex API, `sources` endpoint, queried by ID in batches of 100.

## Licence and citation

The underlying OpenAlex data are released under CC0 (public domain). This curated dataset is released under the Creative Commons Attribution 4.0 International licence (CC BY 4.0). For academic use, please cite this dataset by its DOI and acknowledge OpenAlex as the primary source.

[How to cite this dataset and the article — to fill in.]
