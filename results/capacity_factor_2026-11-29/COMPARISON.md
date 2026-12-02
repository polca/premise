# REMIND 2050 electricity capacity-factor adjustment comparison

> Historical comparison: this run predates the aggregate hydro infrastructure capacity fix. Its reported alpine reservoir hydro outlier is superseded by the follow-up run in [the 2 December comparison](../capacity_factor_2026-12-02/COMPARISON.md).

## Setup

- Scenario: REMIND `SSP2-PkBudg1000`, 2050; full REMIND 3.5.2 input.
- Source: ecoinvent 3.12 cutoff in Brightway project `ecoinvent-3.12-cutoff`.
- Premise: 2.7.0, repository revision `1bb621b8ea75ac6b2049be6f55e2ac75f1db9373`.
- Indicator: EF 3.1 climate change, GWP100, `kg CO2-Eq` per 1 kWh from each electricity output activity.
- Baseline: same build with `update_power_plant_infrastructure` disabled; adjusted run uses the committed method.
- The export used the report-enabled materialization path so the capacity-scaled exchange values were preserved in Brightway.
- Paired by activity name, reference product, location and unit. Scenario-generated Brightway codes differ between exports and are retained separately in the CSV.

## Results

Premise changed 4,312 unit-based infrastructure supplier edges across 1,769 electricity production datasets. We scored 4,809 electricity output datasets, including production, markets and grid transformation activities; all 4,809 paired.

The score changed for 4,396 datasets: 3,898 increased, 498 decreased and 413 were unchanged. The median percentage change was +71.51%; the mean was +223.94%, which is pulled upward by large relative changes from low baseline scores. These are per-activity 1 kWh scores, not a generation-weighted system total.

The largest decrease was onshore wind in Russia (0.07679 to 0.007782 kg CO2-eq/kWh; -89.87%). The largest increase was alpine reservoir hydro in France (0.005480 to 0.2875 kg CO2-eq/kWh; +5,147%). Several reservoir-hydro datasets have similarly large increases. That hydro result is an outlier and should be investigated before treating the adjustment as ready for a release.

### Largest score decreases

| Dataset | Location | Before | After | Change | Change % |
|---|---:|---:|---:|---:|---:|
| electricity production, wind, 1-3MW turbine, onshore | RU | 0.0767949 | 0.00778166 | -0.0690133 | -89.87% |
| electricity production, wind, <1MW turbine, onshore | RU | 0.0750849 | 0.00765045 | -0.0674345 | -89.81% |
| electricity production, wind, >3MW turbine, onshore | ZA | 0.0363918 | 0.0102366 | -0.0261552 | -71.87% |
| electricity production, wind, >3MW turbine, onshore | UA | 0.0358896 | 0.011363 | -0.0245266 | -68.34% |
| electricity production, wind, >3MW turbine, onshore | CA-QC | 0.0258862 | 0.00815539 | -0.0177308 | -68.5% |

### Largest score increases

| Dataset | Location | Before | After | Change | Change % |
|---|---:|---:|---:|---:|---:|
| electricity production, hydro, reservoir, alpine region | FR | 0.00547957 | 0.287526 | 0.282046 | 5147% |
| electricity, high voltage, hydro, reservoir, import from FR | CH | 0.00547957 | 0.287526 | 0.282046 | 5147% |
| electricity, high voltage, hydro, reservoir, import from FR, renewable energy products | CH | 0.00547957 | 0.287526 | 0.282046 | 5147% |
| electricity production, hydro, reservoir, alpine region | AT | 0.00547958 | 0.287526 | 0.282046 | 5147% |
| electricity production, hydro, reservoir, alpine region | HR | 0.00547958 | 0.287526 | 0.282046 | 5147% |

## Artifacts

- `electricity_production_scores.csv`: matched per-dataset scores and deltas.
- `summary.json`: method, scenario, inputs, software revision, match counts and change statistics.
- `run.log`: build and export log.
- Reproduction script: [`dev/compare_electricity_capacity_factor_scores.py`](../../dev/compare_electricity_capacity_factor_scores.py).
