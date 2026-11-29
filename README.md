# \# Metadata-driven Lakehouse (Databricks + Delta Lake)

# 

# One-line summary: config-driven ingestion with medallion layers,

# data quality rules, and a quarantine table, built on the Olist e-commerce dataset.

# 

# \## Architecture

# (diagram)

# 

# \## What it does

# \- Bronze: metadata-driven ingestion of 8 CSV sources with audit columns

# \- Silver: type casting, standardization, rule-based validation, deduplication

# \- Quarantine: rejected rows stored with the rule they broke

# \- Gold: monthly revenue and delivery performance by state

# 

# \## Design decisions

# \- Why metadata-driven (new source = new JSON entry, no code change)

# \- Why Bronze stays all-string

# \- Why quarantine instead of dropping bad rows

# 

# \## Data quality findings

# 8 of 99,441 orders were marked delivered but had no delivery date.

# They were quarantined instead of skewing delivery-time metrics.

# 

# \## Results

# | Table | In | Quarantined | Out |

# |---|---|---|---|

# | orders | 99,441 | 8 | 99,433 |

# | customers | 99,441 | 0 | 99,441 |

# | order\_items | 112,650 | 0 | 112,650 |

# 

# \## How to run

# (setup steps: Databricks Free Edition, catalog/volume, notebook order)

# 

# \## What I'd do next

# Incremental loads with MERGE, CI/CD, orchestration

