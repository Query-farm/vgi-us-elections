<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query US Election Results, District Maps and Campaign Finance in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-us-elections/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-us-elections/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-us-elections/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-us-elections?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/us-elections/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-us-elections</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

US federal elections as SQL tables: certified House, Senate and presidential returns since 1976
and county-level presidential returns since 2000 from the
[MIT Election Data + Science Lab](https://electionlab.mit.edu/data), House seats per state after
every census since 1910, congressional district polygons for **every Congress from 1789 to
today**, and FEC campaign finance. Everything shares the same join keys, so results, maps and
money combine in one query.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/us-elections/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'us_elections' AS us_elections (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-us-elections@v0.2.0 vgi-us-elections-worker'
);

-- Delaware's at-large district in the 118th Congress
SELECT congress, state_po, district, start_congress, end_congress
FROM us_elections.main.districts(118, state := 'DE')
ORDER BY district;

-- States with the most districts in the 119th Congress, with their land
-- area
SELECT state_po, count(*) AS districts,
  round(sum(land_area_m2) / 1e6) AS land_km2
FROM us_elections.main.current_districts(resolution := '20m')
WHERE district <> '98'
GROUP BY state_po
ORDER BY districts DESC, state_po
LIMIT 5;

-- Delaware's 2024 federal candidates who raised money
SELECT candidate_id, name, party, office, district
FROM us_elections.main.fec_candidates(election_year := 2024, state := 'DE')
WHERE has_raised_funds
ORDER BY office, name;
```

## FEC API key

The FEC functions need a free [api.data.gov key](https://api.data.gov/signup/):

```sql
CREATE SECRET fec (TYPE us_elections_fec, API_KEY 'your-key');
SELECT name, party, receipts FROM us_elections.main.fec_candidate_totals(2024, state := 'DE', office := 'S');
```

Without the secret they fail with that instruction; everything else works keyless. Requests
retry 429/5xx with backoff and honour `Retry-After` (api.data.gov allows 1,000 requests/hour).

## Documentation

- **[Orchard: Query US Election Results, District Maps and Campaign Finance](https://query.farm/products/orchard/connectors/us-elections/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/us-elections/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check        # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
make test-unit    # pytest only
make test-sql     # SQL tests through the real vgi extension (stdio)
make live-check   # optional: a few live queries against the real services (network)
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
