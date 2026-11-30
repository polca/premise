# REMIND natural-gas heat infrastructure scaling pilot

## Scope and result

This pilot uses REMIND `SSP2-PkBudg1000`, 2050, and ecoinvent 3.12 cutoff. It
scales the infrastructure exchange for the natural-gas industrial furnace,
natural-gas CHP, and natural-gas residual heat routes. It records the REMIND
region, heat output, thermal capacity, load factor, lifetime, rated
infrastructure capacity, and ecoinvent reference operating hours in dataset
`log parameters`.

The final comparison is in `comparison.json`. It compares matching activities
from databases built with the same heat mapping and inputs; the baseline has
the scaling call disabled. The adjusted Brightway database is
`gasheat-lf-on-remind-2050-v9`, and the baseline is
`gasheat-lf-off-remind-2050-v3`.

## IAM mapping and capacity allocation

The pilot uses these REMIND fields:

- `SE|Heat|+|Gas` for direct and residual gas heat output.
- `SE|Heat|Gas|Combined Heat and Power` for gas CHP heat output.
- `Cap|Heat|+|Gas` for total thermal capacity of the direct-plus-CHP gas heat
  routes.
- `SE|Electricity|Gas|++|Combined Heat and Power w/o CC` and
  `Cap|Electricity|Gas|CHP` for CHP electricity output and capacity.
- `Tech|Heat|Gas|Lifetime` for direct gas heat lifetime and
  `Tech|Electricity|Gas|Combined Heat and Power w/o CC|Lifetime` for CHP
  lifetime. The two REMIND lifetimes match in the input used here.

CHP thermal capacity is inferred as REMIND gas-CHP electrical capacity times
the REMIND CHP heat/electricity output ratio. Direct thermal capacity is total
gas heat capacity minus inferred CHP thermal capacity. This separates the
aggregate gas-heat capacity into a direct route and a CHP route without
assigning the whole aggregate capacity to each route.

Premise's electricity mapping groups the 100 MW conventional and 400 MW
combined-cycle ecoinvent CHP activities under the same REMIND `Gas CHP`
technology. The heat mapping now follows that same technology mapping. Both
CHP activity classes receive the IAM fleet-average load factor and lifetime;
REMIND does not provide a defensible split between those ecoinvent classes.
The ecoinvent heat-market supplier shares remain responsible for their relative
contributions.

## Infrastructure reference data and calculation

- The ecoinvent natural-gas industrial-furnace adapter says its inventory is
  identical to the 1 MW oil industrial furnace. Its separate “about 100 kW”
  statement describes gas input, not the capacity of the embedded furnace
  infrastructure. The oil-furnace market comment gives 1 MW capacity, a
  20-year lifetime, and 5,000 operating hours per year (100,000 lifetime
  operating hours).
- Ecoinvent's 100 MW and 400 MW gas power-plant construction comments state
  180,000 lifetime operating hours. The rated electrical capacities are in
  the infrastructure product names. The heat capacity basis is converted
  using the REMIND heat/electricity output ratio.

The load factor is annual REMIND route output divided by annual generation at
the inferred installed capacity. To retain ecoinvent's existing CHP
co-product allocation, each infrastructure amount is rescaled from its
original amount by the ratio of ecoinvent reference operating hours to REMIND
lifetime operating hours:

```text
new amount = old amount × reference lifetime operating hours
             / (8,760 × calculated load factor × REMIND lifetime)
```

This preserves the existing allocated share of the shared plant while changing
the amount for the IAM utilization and lifetime. Direct heat uses the same
ratio against its single-output furnace infrastructure. Rated capacity is
still used to calculate the load factor and is recorded alongside the
reference-hour assumptions.

## Coverage and checks

The adjusted build contains 48 updated heat-production activities across all
12 non-World REMIND regions:

- 24 direct furnace activities: standard and low-NOx variants in 12 regions.
- 24 gas CHP activities: 100 MW conventional and 400 MW combined-cycle
  variants in 12 regions.

Calculated load factors range from 0.383 to 0.413 for direct gas heat and
0.539 to 0.552 for CHP heat. An independent calculation from the recorded IAM
output and capacity reproduces every load factor. An independent calculation
from each old infrastructure amount, ecoinvent reference hours, IAM load
factor, and lifetime reproduces all 48 new infrastructure amounts exactly at
the stored precision.

The same-mapping GWP comparison covers 54 matching natural-gas heat activities:
48 adjusted furnace/CHP activities and six building-boiler activities that
remain unchanged. For the 24 direct furnace activities, mean GWP100 changes
from 0.07728937 to 0.07728087 kg CO2-eq/MJ heat (mean change -0.0111%; range
-0.0131% to -0.00775%). For the 24 CHP activities, mean GWP100 changes from
0.03118283 to 0.03119093 kg CO2-eq/MJ heat (mean change +0.0252%; range
+0.0102% to +0.0501%). Individual results and infrastructure amounts are in
`comparison.json`.

## Geography and unresolved routes

The transformation resolves each ecoinvent location through the
`BaseTransformation.ecoinvent_to_iam_loc` dictionary. For REMIND, GeoMap maps
Switzerland (`CH`) to `NEU`; the heat pilot then records the IAM region on the
regionalized heat activity. The electricity infrastructure updater now uses
the same class dictionary, with GeoMap as a fallback for synthetic or
otherwise unmapped locations. The heat unit test also exercises a non-IAM
location through this dictionary.

Two building-gas-boiler activities in three locations each remain unadjusted.
The mapped building variable is `FE|Buildings|Heating|Gases`; the current
Premise heat mapping has no corresponding installed-boiler capacity and
lifetime aliases. The industrial `Cap|Heat|+|Gas` aggregate is mapped to the
industrial secondary-heat route, so applying it to building boilers would
conflate different IAM demands. A boiler-specific capacity/lifetime mapping
is needed before those activities can receive load-factor scaling.

Extending to another heat technology is feasible when REMIND supplies annual
useful output, installed capacity, and lifetime for that technology, and the
ecoinvent infrastructure exchange has a defensible rated capacity and
reference operating period. The existing industrial heat-pump path already
has dedicated IAM output, capacity, lifetime, and equipment-capacity mapping;
building boilers are the next unresolved candidate, pending appropriate IAM
capacity data.

## Reproduction context

Scenario CSV: `/private/tmp/heat-pump-gwp-scenario/remind_SSP2-PkBudg1000.csv`

The comparison records its SHA-256, Premise base commit, method, scenario,
Brightway database names, route-level results, and per-exchange audit inputs.
The run used the local working tree; the code changes described in this report
are uncommitted at the time of validation.
