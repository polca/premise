# UVEK integration with Brightpath cleaning

The UVEK background uses the same Premise sector dispatch as ecoinvent. The
background configuration selects UVEK 2026 cut-off and the ecoinvent 3.10
biosphere. Source extraction preserves the native links and exchange data. The
existing activity mappings and quantity conversions identify the native
suppliers used by the shared transformations.

Brightpath handles foreground migration on the reviewed route through
ecoinvent 3.12 cut-off and UVEK 2025. Premise passes the original inventory
activity code so Brightpath can apply owner-specific reviews, restores the CLIC
code for linking, and keeps the migration audit. The planner warning for the
crosswalk is accepted on that reviewed route. Missing or rejected supplier
reviews, ambiguous rules and invalid links still stop the build. The earlier
Premise rule approval and exchange omission ledgers are historical evidence.

## Default scenario

A no-write run loaded the installed UVEK 2026 Brightway source and the
ecoinvent 3.10 biosphere, then prepared the CLIC inputs for REMIND SSP2-NPi
2050 with biomass, electricity and heat. Inventory preparation stopped before
the sector transformations. Replaying the selected CLIC dependency graph one
source cohort at a time exposed 17 blocked supplier findings across 76 CLIC
activities selected from 12 roots. This pass did not reach retained-workbook
preparation or linking to the installed destination inventory.

| CLIC source | Selected activities | First-pass blockers |
| --- | ---: | ---: |
| ecoinvent 3.6 | 27 | 2 |
| ecoinvent 3.7 | 2 | 0 |
| ecoinvent 3.8 | 5 | 0 |
| ecoinvent 3.9 | 27 | 14 |
| ecoinvent 3.10 | 6 | 1 |
| ecoinvent 3.12 | 9 | 0 |

- **IGCC and BIGCC.** The hard-coal IGCC SOx-retention supplier has a review for other owners. Brightpath rejected the primary-alumina route for the aluminium-oxide coproduct from secondary scrap treatment used by four IGCC/BIGCC inventories. The inert-landfill review excludes the two biomass IGCC inventories.
- **Concentrated solar power.** Construction is blocked on ceramic tile, coated flat glass and fresh nitrate salts. Treatment is blocked on used nitrate salts, inert waste, reinforcement steel waste, non-reinforced concrete waste, waste glass, mineral oil, steel and copper handoffs.
- **Electrolysis.** The PEM stack is missing a reviewed global titanium supplier. The PEM balance-of-plant treatment falls outside the existing mixed-plastic waste scope. Nafion membrane production is missing a reviewed European molten-salt-cell sodium supplier.

[Exact supplier identities, review IDs, dispositions and consuming CLIC slugs](uvek-cleaning-default-scenario-findings.json) are recorded with archive and snapshot fingerprints. A zero count means the replay reached the end of Brightpath's conversion for that cohort. The historic 17-sector result has not been reproduced on this route.

## All admitted sectors

The same scenario with all 17 admitted sectors selected 628 CLIC activities
from 177 roots. Independent replay of seven source cohorts found 125 supplier
blockers. Brightpath rejected 38 correspondences, left 34 unresolved and six
pending, and found 47 outside the reviewed owner scope. The cohort replays stop
at the first failing migration stage, so this is a lower bound for the complete
build.
[Exact findings for all admitted sectors](uvek-cleaning-all-admitted-sector-findings.json).

## Published CLIC archive screen

Brightpath's `scripts.audit_clic_uvek_2025` screened CLIC archive
[Zenodo 24278693](https://zenodo.org/records/24278693). Of 4,414 ecoinvent
records, 3,793 had no direct technosphere blocker in the screen. The remaining
621 included missing, rejected, stale and owner-limited mappings, plus source
catalog and foreground-link problems. The other 317 records used native UVEK
2025 backgrounds. This screen targets UVEK 2025 and adds source-evidence checks.
It does not qualify a Premise build or certify the final UVEK 2026 links.

The strongest cross-archive unresolved supplier was global titanium, reported
in 24 records with 133 dependent systems. Other targeted review candidates
include global magnetite for ammonia synthesis catalyst production, the
rejected global flame-retardant flexible polyurethane foam route, and the
US-WECC medium-voltage electricity helper's unreviewed provenance for three
rare-earth records.

The audit used a temporary copy of the Brightpath `cleaning` worktree,
including its mapping edits at capture time. The Premise dependency pins the
published `cleaning` revision so it is installable independently. Brightpath's
analysis can be rerun from a read-only snapshot by invoking
`python -m scripts.audit_clic_uvek_2025 ARCHIVE_DIRECTORY --output coverage.json`.

The focused CLIC, inventory, and source-background suite passed 516 tests with
two skipped. The historical `test_clic_rule_approvals.py` suite still asserts
the superseded Premise approval fingerprints. Its first test fails against
the new Brightpath resources. The previous sector qualifications and the
remaining historical tests still need to be revisited with the reviewed route.
