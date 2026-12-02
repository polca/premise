# REMIND 2050 electricity capacity-factor adjustment: hydro follow-up

## Setup

- Scenario: REMIND `SSP2-PkBudg1000`, 2050; input SHA-256 `fc551c73a874198cb16db6ddb204374e4ffd2606c5b32e49e71684abdbab7300`.
- Source: ecoinvent 3.12 cutoff in Brightway project `ecoinvent-3.12-cutoff`.
- Premise: 2.7.0, branch `feature/load-factor-adjustment`, code revision `34632fbef267e1fae1524cfa7adb74aa19f45376`, plus the uncommitted YAML fix described below. YAML SHA-256: `e02c70bd94b2dd2b5b98d7a5330171fa5d4efc651859d55ead3e282b5d8fd73d`.
- Indicator: EF 3.1 climate change, GWP100, kg CO2-eq per 1 kWh electricity activity.
- Baseline and adjusted builds use the same scenario and settings; only `update_power_plant_infrastructure` is disabled for the baseline. Activities are paired by name, reference product, location and unit.
- Reproduction command:

  ```bash
  conda run -n premise python dev/compare_electricity_capacity_factor_scores.py \
    --scenario-dir /tmp/premise-capacity-comparison/input \
    --scenario-csv /tmp/premise-capacity-comparison/input/remind_SSP2-PkBudg1000.csv \
    --output-dir /tmp/premise-capacity-comparison-after-hydro-fix \
    --source-version 3.12
  ```

## Outcome

All 5,309 electricity activities matched. Infrastructure inputs changed for 2,269 activities (33,390 provider edges). GWP decreased for 3,862, increased for 1,034 and was unchanged for 413 activities. Median score change was -3.72%; mean was -8.65%, with a range of -90.20% to +39.99%.

The previously reported alpine reservoir hydro increase of about 5,147% was an artifact of aggregate hydro infrastructure capacity scaling and is resolved by commit `dd09163f` (`Fix aggregate hydro infrastructure capacity scaling`). In this rerun, alpine reservoir hydro changes range from -37.32% to +6.24% across locations. For example, France changes from 0.005480 to 0.005821 kg CO2-eq/kWh (+6.24%), and Switzerland from 0.005480 to 0.004769 (-12.98%). These score differences follow the corrected infrastructure exchange scaling; the former 0.2875 kg CO2-eq/kWh result is not reproduced.

The rerun also exposed a configuration regression introduced when enabling biomass residual-heat utilization: the ecoinvent 3.12 CHP coproduct-hours branch reads `solid_heat.version`, but that key had been removed. Restoring `version: "3.12"` scopes that special coproduct rule to the database version it was designed for. Other versions continue through the generic solid-heat adjustment path. This is included in the pending PR changes.

## Artifacts

- `electricity_production_scores.csv`: paired activity scores and deltas.
- `summary.json`: scenario, method, software revision, match counts and aggregate change statistics.
- `run.log`: Premise run output.
- The earlier [29 November comparison](../capacity_factor_2026-11-29/COMPARISON.md) predates the aggregate hydro scaling fix and should be treated as historical; its hydro outlier is superseded by this follow-up.
