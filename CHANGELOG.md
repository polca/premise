# Changelog

All notable changes to this project are documented in this file.

## [Unreleased]

## [2.7.4] - 2026-12-11

### Fixed

- Do not fail CDR target coverage when no mapped carbon dioxide removal role
  is active for the scenario year, including IMAGE SSP1-M in 2050 and 2070
  ([#324](https://github.com/polca/premise/issues/324)). Missing IAM export
  diagnostics and target checks for active CDR roles remain in place.

## [2.7.3] - 2026-12-02

### Fixed

- Make Black formatting validation read-only and pin its version. Format checks
  no longer try to commit or push from detached release-tag checkouts.

## [2.7.2] - 2026-12-02

### Changed

- Hold the final declared mining and refining market shares after the last
  observation year when creating future World markets; years before the first
  observation still preserve source markets.
- Use Brightpath's bundled method references by default for openLCA JSON-LD
  exports, including ecoinvent 3.11. Import the matching ecoinvent LCIA methods
  package into openLCA before importing the scenario ZIP to resolve its
  elementary-flow references.

### Fixed

- Remove chemical and land-use labels from exchange amount formula fields in
  the bundled steel and vanadium inventories. Preserve the numeric amounts
  and genuine calculation formulas.
- Define the missing electrowinning parameters in the steel workbook and
  preserve parameter records during export preparation so openLCA can
  evaluate the exchange formulas.

## [2.7.1] - 2026-11-27

### Changed

- Require ecoinvent background versions 3.8 through 3.12. To upgrade a build
  using 3.7 or 3.7.1, supply a supported database and update `source_version`.
  Premise can still migrate supplemental inventories and datapackages authored
  against older releases.
- Use eligible CLIC inventories in consequential builds. Brightpath migrates
  CLIC data between cut-off releases, and Premise applies consequential supplier
  rules and verifies links against the supplied consequential database.
- Use Brightpath to migrate bundled and user-supplied inventories between
  ecoinvent releases. This preserves final-energy biosphere exchanges that
  previously went unlinked on ecoinvent 3.8 and 3.9.

### Fixed

- Select CLIC heat and electricity suppliers across the full set of IAM
  trajectories and market periods. Include the CLIC source for the
  ultra-supercritical coal power plant with carbon capture and storage.
- Preserve country production-volume weights when CLIC replaces bundled PV
  electricity inventories, so regional markets keep their intended weights.
- Resolve legacy biosphere flow names in Brightway exports and normalize
  list and tuple compartments in datapackage and superstructure exports.
- Refine the independent Brightway solve used to cross-check physical audits
  of inventories with ill-conditioned supply chains.

### Upgrading

- Rebuild scenario databases and exports to apply the inventory and linking
  corrections. Supplier changes can affect LCIA results.
- Commercial CLIC screening is available for cut-off and EN15804 builds.

## [2.7.0] - 2026-11-17

This release makes CLIC the standard supplemental inventory pipeline, adds an
optional commercial-license policy, and improves import, validation, cache and
export reliability. Rebuild scenario databases and exports to apply these
changes; updating Premise does not modify saved results.

### Added

- Resolve versioned CLIC inventories from verified Zenodo archives. Select
  required roots from scenario technologies and sector updates, traverse their
  upstream suppliers, and prepare inventories lazily. Retain required workbook
  recipes and user-supplied inventories in the hybrid dependency graph.
- Add `clic_options={"license_policy": "commercial"}` to screen the selected
  CLIC foreground and upstream suppliers. Preserve attribution and ShareAlike
  obligations; block unresolved non-commercial, undisclosed, unknown or
  conflicting declarations, including cached and pinned inventories.
- Add reviewed native manufacturing alternatives and an independently sourced
  methane-pyrolysis reference. Document 57 activity-family rules and 10
  background-supplier rules, with conversions, fallback order, evidence,
  confidence and limitations. Prune dependencies made unnecessary by replacing
  complete assets while retaining shared suppliers.
- Export CLIC version manifests, migration provenance, license and substitution
  reports, and reusable inventory recipes. Freeze archive/version pins,
  replacement choices and relevant fingerprints for replay and cache reuse.
  Generate the complete replacement catalogue from the runtime YAML with a
  documentation drift check.

### Changed

- Use eligible CLIC inventories in consequential builds. Brightpath migrates
  the release in the cut-off model, then Premise applies its consequential
  supplier rules and verifies links against the consequential background.
- Use Brightpath to migrate bundled and user-supplied inventories between
  ecoinvent releases. This preserves the final-energy biosphere exchanges
  that previously went unlinked on ecoinvent 3.8 and 3.9.
- Support ecoinvent background versions 3.8 through 3.12. Builds using 3.7 or
  3.7.1 need a supported background version. Existing inventories and
  datapackages authored against older releases can still be migrated.
- Remove the `inventory_source` constructor selector from `NewDatabase` and
  `PathwaysDataPackage`. CLIC selection is automatic; only required workbook
  inventories remain. Commercial CLIC screening covers cut-off and EN15804
  builds.
- Use reviewed native manufacturing references for newer-source assets when
  building against older backgrounds. Keep strict destination linking and
  record target-compatibility replacements separately from license screening.
- Share normal and incremental sector dispatch, exporter preparation and
  validation stages. Remove unused helpers, obsolete writers and redundant
  scans; reuse activity, supplier, geography and matrix indexes.
- Always produce current semantic certification for production updates and
  exports. Recover missing or stale reports and remove the private implicit
  certification bypass while retaining diagnostic failure reports.
- Expand the workflow and methodology documentation, link inventory sources
  to CLIC, and clarify battery scenarios, source boundaries and coverage gaps.

### Fixed

- Preserve saved scenario bases when source, classification or inventory
  caches refresh. Name combined source checkpoints by their input fingerprints
  and prevent replacement of bases referenced by existing scenario deltas.
- Preserve metadata-backed numeric exchange amounts during compact-store
  relinking and export, and normalize NumPy scalar representations when
  fingerprinting copied replacement inventories.
- Resolve IMAGE DAC and biomass-CCS aliases as ordered fallbacks, avoiding
  overlapping aggregate signals. Make GAINS pollutant alignment independent
  of xarray defaults and report missing CDR outputs with coverage context.
- Complete reviewed import classifications, including battery cells, packs,
  storage modules and component provision. Fill biosphere amounts across
  equivalent compartments without requiring an identical compartment label.
- Derive native gas carbon origin from its suppliers and refresh transport
  exhaust checks against final regional inventories. Use gross-carbon
  accounting for direct CCS combustion checks and IPCC diesel references for
  electricity validation; retain contextual source comparisons for warnings.
- Correct supported metal coproduct resource boundaries, preserve documented
  allocated copper in anode supply, and distinguish secondary recovery from
  virgin extraction. Correct PV metal-conversion metadata for a-Si laminates
  and excluded Series 4/6 templates while retaining their exclusion policy.
- Remove all repeated inventory identities while retaining the first record.
  Select the highest-share external substitute supplier with the list return
  contract required by relinking callers.
- Align provider keys during export and matrix assembly. Preserve CSV numbering,
  validate duplicate datapackage resource names in linear time, and propagate
  original datapackage validation errors.
- Bind hydrogen-compression metadata to the migrated gaseous-hydrogen product
  on older targets without changing purchase quantities or delivery-pressure
  assumptions. Include the frozen synthetic checkpoint-reader fixtures in
  source distributions.

### Upgrading

- Remove `inventory_source` from existing calls, including calls that explicitly
  selected `"clic"`. Keep `clic_options`, `inventory_recipe` and
  `additional_inventories` as needed. Commercial screening remains opt-in;
  default CLIC selection can include non-commercial inventories.
- Review source and LCIA differences when moving from the 2.6 workbook pipeline
  or enabling approximate replacements. Commercial-policy checks cover CLIC
  foreground selection; ecoinvent, retained workbooks and user inventories
  require their own usage rights.
- Retain the matching source database, IAM inputs, sector selection and exported
  inventory recipe for reproducibility. See the
  [2.7 release and migration guide](docs/development/releases-2-7.rst).

## [2.6.0] - 2026-11-02

This release adds physical inventory auditing and EN15804 support, corrects
fuel-carbon and resource attribution, and incorporates reviewed inventory
references. Regenerate scenario databases and exports to apply the corrections;
upgrading does not alter saved databases.

### Added

- Gate package publication on unit tests for both supported Brightway stacks.
  Run modern backend checks in the modern environment and explicitly scope
  modern CSV-reader integration to compatible bw2io versions.
- Add reusable read-only physical inventory audits for premise inventory stores
  and written Brightway databases, with stratified/random/risk sampling,
  physical CO2, water, land and 65 RELICS indicators, independent carbon-origin
  tracing, sourced quantity/ledger contracts and matched campaigns. Export
  scores, coverage, evidence and searchable reports. Include analytical and
  fault-injection pytest checks for carbon misclassification, missing resources,
  unit/sign errors and supplier boundaries.
- Support `system_model="EN15804"` through the existing `NewDatabase` argument.
  Preserve the system-model label during import, transformation and export,
  use native EN15804 scrap suppliers with their reference-output signs, and
  apply the existing attributional behavior where appropriate.

### Changed

- Group Python modules into topic packages, including transport, inventory,
  materials, electricity and reporting. Preserve public entry points and legacy
  module imports for existing callers and cached class paths.
- Apply bundled inventory profiles through shared import preparation. Keep
  supplier choices, explicit recipe guards and version/system-model boundaries
  in data; remove component-specific patch modules and constructor selectors.
- Replace historical workbook replay and audit receipts with complete scientific
  contracts checked against current inventories. Retain canonical vehicle
  quantities, formulas, uncertainty and embedded generation provenance.
- Remove completed investigation scripts, duplicated audit sidecars and remaining
  generated numerical results. Keep reusable auditing, scientific references and
  reference builders; exclude private results from package distributions.

- Consolidate native source corrections and companion-workbook selection in
  declarative import data. Externalize metal attribution, compression assumptions
  and independent audit references with their existing scope and qualifications;
  preserve numerical values. Share photovoltaic lifetime and logging setup, and
  retire unused mapping and comparison-writer code.

### Fixed

- Support Python 3.12 through 3.15 with modern Brightway, NumPy 2 and current
  SciPy, pandas, xarray and PyArrow. Restrict old numerical-library caps to the
  legacy Brightway extra. Remove unused mandatory dependencies
  on `unfold` and `premise_gwp`; these companion tools are installed separately.
  Test each supported Python version in CI, with licensed builds on 3.12 and 3.15.
  Preserve double precision when rescaling cached float32 exchanges under NumPy 2;
  retain compatible pandas and DeepDiff versions for country parsing and Python 3.15.
  Retain PyArrow below 26 on Python 3.12 and in Conda variants for NumPy 1.x
  compatibility, while allowing PyArrow 26 in newer Python pip environments.
  Use flexible Conda channel priority to select compatible pyecospold metadata
  and check numerical-library and exporter imports in every installation job.
  Conda supports Python 3.12–3.14 pending upstream datapackage/cchardet recipe
  updates; Python 3.15 is supported through pip.
  Verify installed Conda artifacts outside the checkout with declared requirement
  checks, exporter imports, a synthetic Brightway LCA and Conda's native dependency
  checker. Require Brotli 1.2 for the archive reader.
  Retire the unsupported legacy Conda variant; legacy Brightway remains tested
  through pip on Python 3.12. Avoid mixing a modern calculator with legacy data.
- Stabilize physical-audit solves across mixed reference-unit scales using
  power-of-two equilibration and residual refinement. Keep strict numerical
  checks and record refinement metadata; document native solver precision
  differences. Batch sampled indicator columns to reduce repeated sparse scans.
- Include lignocellulosic biomass in independent carbon-origin tracing so
  biomass IGCC screening accounts for the main feed alongside fossil utilities.
- Keep licensed LCIA smoke calculations running when private numerical
  references are unavailable. Report omitted regression comparisons explicitly,
  retain version-specific method selection and require finite LCIA results.
- Require Brightpath 1.0.0a14 or newer for SimaPro normal uncertainty export
  using twice the standard deviation. Check actual writer/read-back preservation
  of waste signs and water-unit conversions; replace obsolete variance-based
  test expectations.
- Isolate datapackage staging and remote inventory downloads per call. Include
  only the current scenario and inventory CSVs in datapackages, and clean up
  temporary files after successful or failed operations.
- Refresh rail combustion CO2 origin after regional fuel linking and efficiency
  updates. Use the final supplier's carbon composition while preserving the
  recorded exhaust total, including auxiliary diesel and passenger-train
  combustion wrappers.
- Link recipes explicitly named `market-average hydrogen` to Premise's regional
  IAM hydrogen markets before copying them into scenario regions. Handle native
  liquid, gaseous and medium-pressure merchant market identities while retaining
  hydrogen quantities, uncertainty and existing process-energy inputs. Document
  the adopted 30-bar pipeline-delivery boundary; rebuild scenarios to apply.
- Add 1 kg of in-ground iridium per kg supplied by the economic-allocation
  iridium proxy. This restores missing resource attribution without applying the
  economic allocation factor to the metal content or assuming recovery losses.
  Verify biosphere linking across ecoinvent 3.8–3.12; GWP is unchanged by this
  resource-flow addition.
- Resolve supplementary-inventory supplier gaps using native version aliases,
  consequential HDPE markets and the reviewed ecoinvent 3.8 chemical proxies.
  Keep source quantities and document the geographical and proxy assumptions.
- Align reviewed battery, transport, hydrogen, fuel, carbon-capture and power
  inventories with their documented manufacturing and reference-unit boundaries.
  Package target-specific native profiles, provider-selection helpers and source
  fixtures, and invalidate affected import caches. Preserve cached battery-mass
  precision and match truck compression metadata to its 350-bar storage boundary.
- Preserve fossil combustion CO2 for conventional kerosene and natural-gas
  synthetic kerosene with CCS. Use the configured `kerosene` IAM variable
  instead of the absent `kerosene, from petroleum` label, and include the
  missing natural-gas/CCS pathway in the fossil list. This prevents aviation
  CO2 from being incorrectly reclassified as non-fossil, which understated
  impacts in methods such as EF 3.1 climate change. Fuel quantities and total
  emitted CO2 are unchanged. Rebuild affected scenario databases to apply.
- Preserve anhydrous-LiOH equivalents when custom NCA and NMC811 oxides
  purchase battery-grade lithium hydroxide monohydrate: 0.438071575 and
  0.431062430 kg/kg oxide respectively. Release the added water of
  crystallisation through the existing water-to-air flow. Document the
  inherited, unresolved reaction-water/oxygen discrepancy separately;
  retain source doses, yields, precursor and energy boundaries. Native
  anhydrous suppliers, metal factors and saved results are unchanged.
- Replace the SOEC stack's obsolete mixed Sm/Eu/Gd yttrium proxy with a
  matched, stoichiometric YSZ/YDC pure-oxide reference in the source workbook
  and runtime coefficients. Preserve the existing stack capacity scaling;
  document composition assumptions, source-access limits and remaining
  whole-stack gaps. Retain the 2050 Y target by proportionally reducing Y,
  Zr and Ce together, an explicit prospective assumption; provide fixed-recipe
  and linear-capacity CSV sensitivity exports. Guard the three ceramic rules
  against partial application and retain existing hydrogen lifetime allocation.
  Saved scenarios/results are unchanged; restart Python and rebuild to apply.
- Exclude specialty steel grades using the existing `ecoinvent_aliases.mask`
  name and reference-product entries for the secondary steel route in
  `steel.yaml`. Keep the standard mapping loader and market-selection code;
  remove the separate generic-market field and custom Python filter. Retain
  ordinary carbon/structural and generic low-alloyed electric steel across
  versions, with existing IAM route quantities and consequential policy.
  Specialty production remains available through other-steel regionalization.
  Saved scenarios/results are unchanged; restart Python and rebuild to apply.
- Include a separate nominal Pt hardware-coating calculation in the matched
  PEM Pt total: 0.124184 kg/MW for anode PTLs plus 0.157692 kg/MW for bipolar
  plates. The user-selected reference uses 100 nm on both nominal flat faces,
  with NREL footprint data and NIST Pt density; plate-coating thickness/face counts
  are explicit assumptions, not measured complete-stack data. Replace the
  previous direct Pt amount once, retaining prospective electrode reductions
  and existing lifetime allocation. Provide one-face, thin-film, active-area
  and omitted-coating diagnostic exports; document process/geometry gaps and
  retain prior coefficients. Record the design description in exchanges.
  Saved scenarios/results are unchanged; restart Python and rebuild to apply.

- Restore prospective reductions for the matched PEM catalyst design instead
  of holding its 2022 baseline constant. Apply NREL 87625's paired low-loading
  case (0.4 mg Ir/cm², 0.1 mg Pt/cm²) in assumed 2050, with linear loading
  reductions after an explicit 2022 knot. Keep the operating point at
  2 A/cm² and 1.9 V: 2050 intensities are 0.105263 kg Ir/MW and 0.026316 kg
  Pt/MW. The source does not date achievement or demonstrate unchanged
  durability; document the calendar and retained-lifetime assumptions. Keep
  a constant-loading sensitivity, with a separate CSV export option, and
  preserve complete-design guards. Saved scenario results are unchanged.

- Replace independently combined PEM catalyst observations with the matched
  NREL 87625 baseline: 0.526316 kg Ir and 0.263158 kg Pt per nominal MW of
  stack DC capacity, with zero Ru for this pure-Ir design. Use this baseline
  through 2022 and the matched prospective loading trajectory described above
  thereafter, with a constant-loading sensitivity available separately.
  Guard the complete catalyst group before changing inputs; preserve source
  recipes if required suppliers or supported intensities are unavailable.
  Package primary-source inputs, historical observations, citation mismatch,
  limitations and an offline CSV updater. This covers active-electrode catalyst;
  hardware coatings follow the separate reference described above. Other
  materials, processing and full system performance retain documented gaps.
  Lifetime allocation and saved results are unchanged; rebuild scenarios to
  apply it.

- Apply the configured PEM-electrolyzer iridium trajectory when its requested
  metal market is absent, using an explicit fallback to the existing refinery
  input. Require the same product, kilogram unit, unique supplier/geography
  and one-kg reference output. Preserve ambiguous or incompatible recipes with
  diagnostics; keep a valid configured market preferred. Record the actual
  supplier and selection in provenance and direct-metal comparisons. Source
  intensities, stack lifetime, supply mixes and other metal rules are unchanged;
  the trajectory is enabled, not independently validated as a catalyst design.
  Rebuild scenarios to apply it; saved results are unchanged.
- Reconstruct vanadium redox-flow electrolyte on a documented 1.6 M V,
  4.2 M sulfate reference instead of mixing one litre of the original,
  excessive-V2O5 recipe with one kilogram of output. Include electrochemical
  preparation electricity, oxygen release, acid-carried water and freight
  proportional to corrected feed mass. Derive nominal capacity from both
  reservoirs' paired vanadium charge at an explicit 1.25 V reference potential;
  hold the resulting design fixed instead of halving unchanged equipment by
  2050. Align installed mass, lifetime stack replacement, VRFB-specific disposal
  and the standalone electricity service. Package sources, assumptions and an
  offline updater; invalidate import caches. This is a transparent reference
  model with remaining performance and process-coverage gaps, not a validated
  commercial design. Rebuild scenarios to apply it; saved results are unchanged.
- Restore the recognized native passenger-car combustion drivetrain's aluminium
  input to its published historical source in ecoinvent 3.10–3.12 cutoff.
  Correct manufacturing scrap and proportional post-consumer aluminium together,
  preserving the inherited recovery fraction as a treatment proxy. Guard the
  complete native production/waste-market/treatment chain, preserve relative
  uncertainty and provenance, and invalidate affected source caches/checkpoints.
  This removes excess aluminium; it does not resolve the separate ferrous-scrap,
  fluid/reference-mass or complete treatment-mass discrepancies. Rebuild scenarios
  to apply it; saved databases and results are unchanged.
- Replace the whole-combustion-engine material proxy in all 17 BEV/FCEV car
  production inventories with separate electric gearbox/cooling and provisional
  common auxiliary-battery inputs. Preserve nominal combined component mass,
  separate electric modules, traction batteries, fuel cells and driving specs.
  Update both passenger-car final-energy wrappers; exclude the labelled common
  auxiliary battery from their energy-specific boundary. The full vehicles
  retain the prior direct lead burden as an explicitly historical proxy.
  Add sourced component manufacturing/scrap/treatment inventories, an offline
  update script, import ordering and cache invalidation. Existing ICE/hybrid
  inventories and saved scenario results are unchanged.
- Preserve mobile all-solid-state battery (ASSB) chemistry shares instead of
  assigning polymer, oxide and sulfide batteries to sodium-ion. Add distinct,
  documented reference-design inventories and capacity markets: LFP/PEO-LiTFSI,
  NMC811/LLZO and NMC811/LiGPS/LiPS. Reconstruct their per-kWh materials from
  published sources, normalize the sulfide cathode/yield basis and restore
  original area-based nickel-plating units. Include explicit pack-hardware
  and treatment proxies; hold baseline designs fixed without an assumed
  density trajectory. Package source provenance and an offline workbook
  generator. Check positive chemistry coverage before changing any shares
  or masses so unsupported chemistries cannot be silently substituted or
  discarded by normalization. Rebuild scenarios; saved results are unchanged.
- Normalize the recognized Canadian integrated cement plant's refractory input
  to one plant for ecoinvent 3.11 and 3.12. Its original numerator used the
  lifetime output of all 13 surveyed plants, overstating refractory intensity
  in the national-average clinker route by a factor of 13. Guard the exact
  source identity and coefficient, preserve relative input uncertainty, and
  record the correction in source comments. Revise affected source-cache keys
  so existing lists and compact checkpoints cannot bypass the correction.
  Other plant inputs and clinker/cement allocations are retained. Rebuild
  scenarios to apply this source normalization.
- Propagate triangular battery-mass uncertainty through the inverse of cell
  energy density: positive lower mass bounds follow maximum density and
  upper mass bounds follow minimum density. Preserve the reversed ordering
  for signed disposal bounds and support positive magnitude bounds with a
  negative sign flag. Manufacturing and equal-mass disposal now retain
  mirrored ranges over time; deterministic amounts and modes are unchanged.
- Match both NMC955 capacity markets to the manufactured pack's 72.591% cell
  mass fraction, replacing the generic 71% assumption. At the unchanged 2020
  mean cell density, buy 4.05171 kg pack/kWh instead of 4.14250 kg. Recalculate
  manufacturing and equal-mass end-of-life uncertainty bounds from the same
  cell fraction, preserving formulas and cached values. Rebuild scenarios to
  apply this allocation correction; cell-density and lifetime assumptions
  require separate validation.
- Give NMC955 cells a dedicated dry silicon-graphite anode mixture instead of
  buying a complete anode that already contains collector foil. Keep 0.2 kg
  dry paste and 0.12 kg separate copper foil per nominal kilogram of cell.
  Implement the documented 9% graphite substitution as 85.54% graphite,
  8.46% silicon and 6% additives/binders in dry paste. Retain documented
  mixing/drying energy, solvent and infrastructure through an explicit source
  proxy. See the batteries documentation for the source basis and remaining
  capacity, lifetime and whole-cell mass limitations. Rebuild scenario databases
  to apply this correction.
- Normalize the NMC955 battery market to purchase 1 kg of complete battery
  production per kilogram sold, replacing the erroneous 0.72591 kg purchase.
  The 0.72591 kg cell fraction is already included inside pack manufacture;
  applying it again at market level understated manufacturing inputs. Preserve
  that internal cell fraction and market freight. Rebuild scenario databases
  to apply this correction; cell chemistry and performance require separate
  validation.

### Tests

- Replace workbook hashes and recipe fingerprints with explicit scientific
  quantities, source contracts and canonical export comparisons.
- Refresh ten individually reviewed LCIA regression references while retaining
  the existing 3% tolerance. Document the historical rebuilds and the effects of
  sulfate and road-transport corrections.
- Add regression coverage for regional hydrogen links, EN15804 behavior, native
  inventory selection and iridium resource attribution.

### Documentation

- Document reviewed battery, PEM, GaAs PV and transport assumptions, including
  sensitivity results, changed inventory boundaries and unresolved coverage.
  Distinguish resource-attribution corrections from changes in physical recovery
  or manufacturing performance.

## [2.5.5] - 2026-10-15

This release refreshes passenger-car and truck inventories, corrects vehicle
energy and battery accounting, and makes metals transformations more
conservative where source coverage is incomplete. Regenerate scenario databases
and exports to apply these changes; upgrading does not change saved databases.

### Changed

- Refresh the 2020 passenger-car catalogue and regional-delivery truck
  inventories using current carculator models, with documented powertrain,
  driving-cycle and component proxies. Runtime scenario generation uses the
  packaged inventories and requires no carculator installation.
- Rebuild final-energy transport activities from their corresponding vehicle
  services and manufacturing inventories. Normalize electricity and fuel use
  to one MJ using final scenario energy demand, propagate battery sizing and
  refresh direct emissions after the emissions update.
- Consolidate shared vehicle components across car, truck, bus, shipping and
  final-energy inventories. Use the refreshed EV chargers without stationary
  storage buffers. Keep provenance and noise audit sidecars under `dev/` and
  parameter snapshots under `tests/data/`, outside runtime package data.
- Remove 28 redundant model-suffixed car/truck component definitions and reuse
  15 existing canonical suppliers. Relink surviving car, truck, final-energy
  and rail inputs without changing their amounts. Preserve canonical recipe
  uncertainty and model-specific provenance in consumer comments and the audit
  manifest. Rebuild scenario databases to apply this source-inventory cleanup.

### Fixed

- Apply market `efficiency` filters in external scenarios the same way as
  production pathways: plain flow names under `includes` no longer raise an
  AttributeError, and `excludes` is now applied instead of ignored.
- Keep the efficiency `excludes` of every variable in an external
  scenario. Only the last variable's excludes were kept, so flows the
  other variables excluded were scaled anyway. Results change for configs
  where two variables exclude the same flow type.
- Avoid recursive regional-to-World fuel-market links by preferring direct
  fuel-production suppliers when a mapped source market has the same product
  identity as the prospective market.
- Preserve vehicle battery-sizing and exchange-role metadata through source
  caches and compact checkpoints. Include vehicle, final-energy and
  battery-capacity workbooks in supplementary-inventory cache keys so changed
  specifications invalidate cached imports.
- Refresh 2020 passenger-car PHEVs with paired capacity/mass calibration and
  one physical battery across both driving modes. Preserve the calibrated
  density offset when applying future chemistry-density improvements, using
  the existing constant-range arithmetic. Sources, explicit mass/size proxies
  and the MIX-market physical-mass boundary are recorded in dataset metadata.
- Refresh hybrid car/truck hot exhaust with the shared model's corrected
  petrol/diesel deterioration lookup. Preserve cold starts, fuel demand and
  PHEV driving shares. Document combustion-engine ageing as a hybrid proxy;
  the retained high truck NOx coefficients remain scientifically unverified.
- Refresh all eight FCEV cars with the approved power-scaled Mirai pack and all
  seven FCEV trucks with paired AKASOL pack ratings, including truck charging and
  discharge constraints. Small FCEV truck motors use 57/129 kW proxies. Preserve
  net electrical allocation, complete physical mass, nominal capacity-market
  purchases, original names and documented manufacturing-proxy limitations.
- Add finite high-power HEV truck storage and corrected PHEV capacity/replacement
  purchases. Keep manufacture and disposal within the battery-capacity markets.
- Preserve BEV/PHEV baseline range with simple future capacity/mass arithmetic
  and chemistry-density trends. Lighter BEV truck batteries increase payload at
  fixed utilization, consistently reducing kilometre-based burdens per tonne-km.
  Corrected FCEV hardware and hydrogen tanks retain their 2020 design.
- Resize the ten battery-electric bus variants with operating electricity use
  to preserve their 2020 range, occupancy and replacement policy. Retain MIX/LTO
  capacity suppliers; apply density and chemistry changes in capacity markets.
- Apply the configured density trajectory to NMC532 capacity markets, including
  manufacture and end of life. Retain NMC523 aliases for older inventories.
- Restore optional mapped vehicle energy-intensity signals and use the approved
  REMIND Large Car/SUV efficiency-only fallback without copying SUV fleet volumes.
  Keep documented fossil LPG supply where no IAM pathway exists.
- Preserve vehicle/model/component sources, baseline specifications and final
  regional fuel/battery metadata through import and export. Declare the material
  conversion for regenerated truck frames. Bus and two-wheeler vehicle designs
  retain their previous inventories, with shared component links consolidated
  and electric-bus battery-sizing metadata added separately.
- Include petrol alongside electricity in every gasoline plug-in hybrid car's
  operating-fuel mapping, and recognize petrol in the gasoline hybrid mapping.
  IAM efficiency improvements now affect both PHEV energy inputs; final fuel
  carbon accounting follows the corrected purchases. Rebuild scenarios to apply.
- Couple explicitly identified vehicle hydrogen tank-compression electricity
  to final hydrogen demand, preserving other electricity uses. Align refreshed
  car/truck preparation with the pipeline inventory's documented 30-bar
  delivery and 700-bar tanks (2.45062 kWh/kg H2). Preserve the role through
  Excel import and regional relinking, and validate the final energy balance.
- Refresh car/truck fossil and non-fossil CO2 from the final linked fuel
  suppliers after regionalization and efficiency adjustment, using the fuel
  module's shared reclassification routine. Scale stored CO2 transfers with
  their exchanges and validate each carbon fraction independently. Rebuild
  scenarios to apply this correction; existing saved databases are unchanged.
- Preserve reference energy when creating petrol, diesel, gas and other fuel
  blends; normalize IAM energy shares before supplier-unit conversions. Record
  supplier carbon origin and oxidation potential, including DAC and mixed
  captured-carbon sources, and validate energy rather than summed fuel mass.
- Use the documented 46.5 MJ/kg delivered-CNG value in refreshed car/truck
  purchases and vehicle accounting. Preserve compression recipes and disclose
  the difference between upstream gas energy and delivered fuel energy.

- Regionalize vehicle-grade natural-gas compression before its market, so CNG
  consumers reach regional gas and electricity suppliers. Preserve compression
  quantities and losses, and make original geographic forwarding activities
  supply one kilogram per kilogram. Rebuild scenarios to apply the correction.
- Replace automatic car/truck pollutant clamping with read-only plausibility
  diagnostics. Preserve cold-start, evaporative and speciated emissions and
  their uncertainty metadata; retain IAM efficiency adjustments.
- Match transport air pollutants by explicit species aliases and EURO classes
  by complete labels. Keep methane separate from NMVOC, THC separate from PAH,
  and PM2.5 separate from coarse particles; resolve EURO-VI and EURO-6ab correctly.
- Report unavailable emission boundaries and fuel references explicitly, retain
  errors for invalid masses/units, and tolerate roundoff at diagnostic thresholds.
  Regenerate exported databases to receive these changes.
- Preserve source metal inputs when component scope or temporal support is
  unverified, including rules based on mixed vehicle/motor observations or
  unverified shared-magnet conversions. Record per-series source-year ranges
  and explicit gap decisions.
  Unsupported years no longer imply an endpoint-held material forecast.
- Preserve consequential marginal markets and substitution resource flows
  instead of applying average-share and economic-allocation corrections. In
  the ecoinvent 3.12 IMAGE SSP2-M 2050 metals audit, this restores copper
  extraction from 3.00488 to 0.90723 kg Cu/kg cathode, matching the source model.
- Preserve metal markets with unsupported years or incomplete transport
  coverage before creating proxies. Report missing origins and their fraction
  of primary supply, and distinguish observed zero distances from missing data.
- Restore cobalt and primary zinc extraction attribution in attributional
  databases after upstream checks encountered electricity or process-input
  loops. Match material inputs by
  product and kilogram unit, and plan zinc concentrate attribution boundaries
  across regional producers. Keep missing links and unsupported cycles
  unresolved, and preserve secondary-supply safeguards.
- Check metal-intensity units and use kg metal/kg motor for EVs. Distinguish
  missing intensities from zero and record every material-rule outcome. Reject
  overlapping writes; preserve the shared ICEV engine until its conflicting
  vehicle-specific component assumptions can be represented separately.
- Retain small metal producer shares and all freight modes, sum routes by
  country, and apply the primary transport fraction once. Preserve source
  markets explicitly when a supplier route is unavailable; validate the shares
  actually applied and resolve serialized selectors consistently.
  Select air freight in tonne-kilometres instead of aircraft manufacture in units.
- Exclude recycling from virgin-resource additions, preserve non-metal resource
  flows, and check upstream resource supply through markets. Reset uncertainty
  on intentional zeros and rescale positive corrected resource distributions.
  Preserve primary extraction when a mine consumes trace metal reagents.
- Preserve metals diagnostics and applied-share mappings through compact
  inventory serialization. Add paired RELICS resource-use and climate audits.

- Constrain PyArrow to versions below 26 across pip, Brightway extras and conda.
  PyArrow 26 requires NumPy 2 and prevented test collection with premise's
  NumPy 1.x dependency. Check the numerical runtime imports explicitly in CI.
- Include documentation build inputs and checking scripts in the source
  distribution, and exclude locally downloaded IAM scenario files from release
  archives. Restore Sphinx logging after loading the lazy build API so autodoc
  imports cannot silently disable build warnings.

- Correct the HDPE-lined 700-bar hydrogen tank inventory in `lci-trucks.xlsx`
  to one kg of dry assembly using the published material sum. Convert
  manufacturing electricity from MJ to kWh and retain processing services
  separately from material mass. Document the source inconsistencies and verify
  the quantities after Excel import on both supported Brightway stacks.
- Restore the aluminium-lined 700-bar hydrogen tank supplier in
  `lci-rail-freight.xlsx`, preserving corrected dry-mass and manufacturing-energy
  quantities. Verify that bundled hydrogen-tank consumers, including fuel-cell
  locomotives and final-energy passenger-train activities, resolve uniquely.
- Require a fresh ecoinvent 3.12 cut-off build, Brightway export and LCIA
  regression checks in CI before dependent publication jobs can run. Missing
  credentials fail this gate on pushes and same-repository pull requests;
  external fork pull requests retain the unlicensed test suite.

### Documentation

- Close the vehicle campaign and replace superseded inventory/cycle descriptions
  with the final 2020 catalogue, retained proxy limitations and verification
  scope. Update model sources and paired battery references. Incremental EF 3.1
  results are retained; no complete original-legacy-versus-final comparison is
  claimed. Rebuild saved databases to receive the inventory corrections.
- Document conservative metals defaults and remaining requirements for future
  mining and recycling scenarios. Add reproducible paired RELICS results for
  95 available markets and 65 indicators, six validated build configurations,
  and evidence tracing the motor-component and consequential copper issues.
- Update the README and release guide for 2.5.5, including constant-range bus
  sizing, final-energy normalization and the NMC532 density correction.

## [2.5.4] - 2026-10-07

### Fixed

- Correct attributional allocation in the South African vanadium source
  inventory (#286). Replace the ilmenite and sodium-sulfate substitution
  credits with documented economic allocation of shared burdens. Assign
  mining resources to their respective products, preserving the vanadium
  and iron carried by magnetite and assigning titanium to the ilmenite
  co-product. This removes the avoided-ilmenite extraction credit that could
  produce negative titanium totals after the metals update.
- Normalize the South African vanadium intermediates to one kilogram,
  preserving the existing steel/slag allocation and the Chinese route.
  Align lognormal uncertainty parameters with the corrected exchange amounts
  and retain waste-treatment and recycling directions.
- Invalidate the additional-inventory cache when the vanadium workbook
  changes. Existing exported databases must be regenerated to receive the
  correction.

### Documentation

- Document the allocation prices, proxy limitations and the unresolved
  physical vanadium-yield inconsistency in the published source tables.

## [2.5.3] - 2026-10-07

Brightpath now powers Premise's exports to openLCA and SimaPro. For openLCA,
Premise produces native JSON-LD packages containing processes, flows, units,
and provider links, replacing the previous route through openLCA-compatible
SimaPro CSVs. For SimaPro, Brightpath produces more accurate CSVs with corrected
elementary-flow mappings, units, classifications, waste-treatment conventions,
and metadata that respect SimaPro Desktop's import requirements.

### Breaking changes

- Require Python 3.12 or newer in the Python package and both Conda variants.
  Align CI and documentation builds with Python 3.12.
- Require `brightpath>=1.0.0a4,<2` from PyPI or the `romainsacchi` Conda
  channel. Brightpath is installed as a package dependency; no GitHub source
  installation is needed.
- Use Brightpath exclusively for SimaPro CSV and openLCA JSON-LD exports.
  Remove the legacy CSV writer and the `backend`/`format` export selectors.
  openLCA exports require a matching local LCIA method package and currently
  support ecoinvent 3.8 and 3.12.
- Replace implicit external-scenario absolute-efficiency clipping with explicit,
  optional `bounds`. Datapackages that relied on the former implicit limits
  must declare their intended bounds; unbounded targets are applied as supplied.

### Added

- Export each scenario directly to an openLCA JSON-LD ZIP with linked providers,
  scenario-specific process/product UUIDs, and a biosphere coverage report.
  Match elementary flows against the supplied ecoinvent LCIA method package;
  preserve unmatched flows and report method-package conflicts explicitly.
- Add optional minimum/maximum bounds and combined electricity/heat diagnostics
  for external absolute-efficiency targets. Record requested and applied
  efficiencies, preserve missing targets, and apply adjustments consistently
  to technosphere and biosphere exchanges.

### Changed

- Export SimaPro scenarios through Brightpath with ISIC folders, scenario
  provenance, preserved reference quantities and uncertainty, and a JSON report
  listing classification fallbacks and excluded biosphere exchanges. Retain
  Premise's certification, preparation and automatic reporting workflow.
- Place exported processes in nested ISIC division/group/class folders with
  official UN titles and numeric ordering, with unambiguous product/unit
  matching and CPC fallbacks. openLCA folders omit scenario wrappers while
  retaining scenario identity in process and product UUIDs.
- Explain Brightpath setup, format conversion, import steps and coverage reports
  in the SimaPro and openLCA export guides.

### Fixed

- Preserve total emitted CO2 when reclassifying fossil and biogenic carbon in
  gas and liquid-fuel blends, including inventories with carbon capture.
  Repeated updates replace earlier transfers instead of accumulating them;
  retain capture inputs, air compartments, negative flows and uncertainty.
  Handle missing compartment metadata. Regenerate existing scenarios to apply
  these corrections.
- Apply GAINS pollutant reductions to every matching compartment and alias,
  once per activity, in both dictionary and compact-store inventories.
- Correct Swiss reservoir and pumped-storage evaporation while conserving
  each inventory's turbine-water balance and relative uncertainty. Reject
  incomplete or invalid water balances.
- Match biosphere migrations by UUID or complete flow identity, including
  compartments and units, instead of names alone. Remove stale provider links
  and invalidate caches created with the former migration rules.
- Keep external efficiency adjustments local to their copied, regionalized
  providers without changing shared background consumers. Preserve allocation,
  self-inputs, and the intended replacement scope.
- Retain every scenario-variable mapping when pathways share a new inventory,
  and preserve export mappings during direct regionalization.
- Close the underlying scenario-array ZIP file before replacing its destination
  so exports work on Windows. Remove temporary files after failed or interrupted
  writes and preserve any existing export when writing, closing, or replacing fails.
- Include IAM-region coverage in high-, medium-, and low-voltage electricity
  market comments. Preserve scenario provenance in period-average markets and
  append coverage after their averaging description, for all export formats.
- Correct SimaPro Desktop import failures using Brightpath 1.0.0a4: bounded
  process identifiers, waste-specific allocation fields, and early text-limit
  checks. Keep generated system-description labels within 50 characters and
  shorten ISIC folder components to at most 60 characters with an export-report
  mapping. Include the required system-description category and preserve the
  native volume-based salt-water resource name.
- Preserve supported SimaPro final-waste indicators instead of removing all
  inventory indicators. Use Brightpath's retained biosphere flows and
  product-aware category types across ecoinvent releases. Preserve explicit
  categories, report unresolved product-role fallbacks, and reject fallbacks
  that conflict with resolved non-waste status. Unsupported indicators remain
  individually reported exclusions.
- Remove eight conflicting ecoinvent 3.8 biosphere UUID aliases using the
  imported XML definitions. Preserve openLCA method-package metadata conflicts
  as separate, uncharacterized flows with explicit coverage diagnostics.
  Reject missing or ambiguous providers before publishing the archive.
- Avoid false emission and electricity-efficiency validation failures for valid
  zero factors and floating-point roundoff, while retaining checks for material
  discrepancies and electricity-share shortfalls.
- Restrict electric-motor and wind-turbine material mappings to equipment
  reference products, preventing aluminium scrap co-products in ecoinvent 3.12
  EN15804 from triggering inappropriate capacity conversions.
- Add the missing ISIC 3530 and CPC 17300 classifications for nuclear
  cogeneration heat, resolving the classification warning during import.

### Validation

- Require Brightpath export integration tests to run instead of skipping when
  the dependency is unavailable. CI and Conda package checks verify its APIs.
- Confirmed a complete REMIND SSP1-PkBudg1000 2050 export from ecoinvent 3.12
  cut-off imported into SimaPro without errors or warnings. This verifies
  import structure for that scenario; SimaPro LCIA equivalence remains unverified.
- Refreshed 33 LCIA regression references after the photovoltaic inventory and
  fuel-carbon accounting updates, retaining the existing tolerances. Verified
  130 scores across 26 scenario builds and nine source/system-model cases.
  Added an isolated-build validation utility and documented the
  [reference review](docs/development/lcia-regression-reference-review.md).

## [2.5.2] - 2026-09-10

### Added

- Added a configurable fuel-energy floor for mapped conventional combustion
  passenger cars with an IAM efficiency signal. The default is 0.852 MJ LHV per
  vehicle-kilometre, a provisional compatibility guardrail inherited from the
  existing validator, not a validated physical minimum. The configuration in
  `premise/data/transport/car_energy_floor.yaml` supports disabling the floor
  and powertrain/size overrides.

### Changed

- Accelerated structured change-report generation while preserving audit rows
  and workbook contents; see [benchmark details](benchmarks/change-report.md).
- Extended IEA PVPS 2026 inventory compatibility across supported ecoinvent
  versions and system models, with supplier migrations and classifications.
- Updated the bundled IAM scenario source to Zenodo record 22227290 and reject
  retired REMIND pathways that are absent from the archive before downloading.

### Fixed

- Corrected passenger-car fuel selection so petrol and gasoline market inputs
  receive IAM efficiency adjustments without scaling vehicle-manufacturing
  inputs. The additional energy-floor correction preserves fuel proportions
  and fossil/non-fossil CO2 shares without scaling infrastructure or non-exhaust
  burdens.
- Preserved and rescaled exchange uncertainty when disaggregating imported
  inventories instead of changing amounts alone.
- Excluded electrical-installation inputs from photovoltaic efficiency updates.
- Aligned REMIND chemical final-energy variable aliases with the scenario files.

## [2.5.1]

### Changed

- Accelerated structured change-report generation by avoiding repeated inventory
  snapshots and exchange normalization, and skipping unchanged activities when
  safe. A three-run benchmark on `ecoinvent-3.12-cutoff` reduced median report
  runtime from 317 to 95 seconds (3.33× faster), preserving all 981,910 audit rows
  and workbook contents. Added reproducible profiling and comparison tools;
  see [benchmark details](benchmarks/change-report.md) for memory measurements.
- Updated the bundled IAM scenario download source to the published Zenodo
  v2.5.0 record 22227290.
- Replaced the IEA PVPS 2021 core with inventories
  from IEA PVPS Task 12 report T12-33:2026. The new supply chains cover
  single-Si (a TOPCon/PERC mix), multi-Si and CdTe technologies, including
  manufacturing, installation and electricity production.
- Extended residential, commercial and combined PV electricity mixes to 250
  locations: 249 ISO countries and territories plus Kosovo. The extension uses
  the report's 33 national recipes, 2023 IRENA PV generation weights and the
  country solar yields retained from `lci-PV.xlsx`, with documented substitutes
  where country data are missing. The 12 reference-system electricity datasets
  retain their alternative annual yields of 1000 and 1300 kWh/kWp.
- Linked UVEK/BAFU background inputs to ecoinvent suppliers, with documented
  geographical substitutions and unit conversions. Completed the US multi-Si
  wafer market by assuming domestic US production. Removed unused batteries,
  avoided-burden datasets and redundant CIGS and perovskite-silicon tandem
  inventories from the new core. Existing CIGS, perovskite and GaAs supplements
  remain available separately. The new core also applies to older ecoinvent
  versions and consequential modelling through Premise's migration system.
- Added PV supplier migrations, consequential co-product mappings and biosphere
  aliases. Import audits pass without unlinked exchanges or ignored biosphere
  flows for ecoinvent 3.9–3.11 cut-off and consequential, and 3.12 consequential.
  Both 3.8 models import without unlinked technosphere exchanges, but omit nine
  nitric-acid air emissions per import because the flow is absent from the 3.8
  biosphere. Older-version supplier proxies include the Swiss lean-concrete
  market and global sodium-hydroxide market; these do not retain all original
  production specifications. PV workbook changes invalidate inventory caches
  for all versions and system models.
- Updated PV efficiency handling for mixed module inputs and 10 MW systems,
  preserving capacity metadata through caches and scaling module-dependent
  mounting, recycling and cleaning consistently.
- Reorganized the documentation into Getting started, User guide, Methodology,
  Reference and Development sections, retaining existing page and section links.
  Standardized explanations across 25 sector chapters and added process diagrams
  showing their inputs, transformations and outputs. Checked descriptions against
  current code and removed outdated behaviour and internal maintenance narratives
  from the methodology.
- Matched the documentation design to Premise Hub, with a lighter navigation
  sidebar, clearer nested sections, responsive layouts, homepage cards and a
  favicon. Simplified technical wording and distinguished Python environments
  from Brightway projects throughout the guides.
- Put change reports before validation reports in the User guide, explained
  validation results through the workbook, and moved detailed validation code
  examples to Development. Expanded guidance on tracing impact-score changes
  and distinguishing exchange, scenario and structural uncertainty. Added the
  Scenario Explorer link and clarified ScenarioLink's Activity Browser 2.x-only
  compatibility.
- Moved the runtime material-product rules and technology conversion factors
  from Excel to versioned, validated YAML files.
- Compiled material updates by exact activity and rule, removing repeated
  regional processing and making provider selection deterministic.
- Preserved the component-based material structure of `EPR construction`
  instead of adding plant-level material overlays whose system boundary can
  overlap with EPR components.

### Fixed
- Stopped advertising retired REMIND `PkBudg1150` and `PkBudg500` pathways
  that are absent from the current Zenodo IAM archive. Requests now fail before
  download with the missing filename and local-file alternatives.
- Retried temporary IAM scenario download failures and prevented incomplete
  downloads from becoming cached scenario files. Failed downloads now raise
  the original network or HTTP error.
- Aligned Conda runtime dependencies with the package requirements, including
  the missing cache-locking dependency, and enabled CI for packaging changes.
- Restored Wurst-compatible activity parameter records in both Brightway writers,
  fixing the `TypeError` when extracting databases exported by premise 2.5.0
  ([#306](https://github.com/polca/premise/issues/306)). Existing parameter
  comments and uncertainty metadata are preserved. Premise's extractor also
  retains scalar parameter values from affected databases.
- Preserved the IEA PVPS 2026 silicon-cell material inventories during metals
  updates, avoiding capacity-based additions on top of metallization pastes.
  Material overrides now require an explicit conversion with the expected
  activity unit; missing conversions no longer default to one.
- Added capacity conversions for three generated direct-drive wind variants,
  declared the existing mass-based lorry-frame conversion, and excluded redox
  flow battery stacks from the solid-oxide fuel-cell material mapping.
- Restored columnar activity identity fields when a cleared mapping is updated,
  fixing native Brightway export of prepared compact inventories.
- Limited future scenario-inventory cache buildup with a startup sweep for
  managed checkpoints and incomplete writes unused for more than 24 hours.
  Cleanup is skipped while another `NewDatabase` instance is alive and preserves
  referenced base checkpoints. Existing unmarked checkpoints and reusable source
  caches remain untouched. Set `cleanup_expired_caches=False` to skip the sweep;
  restart existing premise processes so all builds participate in locking.
- Resolved the renamed high-grade gallium market for material updates in
  ecoinvent 3.11 and 3.12, fixing six missing-provider warnings in nightly
  certification while retaining the supplier name used by older versions.
- Applied all configured product rules for a material, including both cast and
  wrought aluminium for eligible nuclear-power datasets.
- Restricted material replacement to technosphere exchanges so similarly named
  biosphere exchanges are not removed.
- Added rule-specific provenance for applied, skipped, and unavailable-provider
  decisions and for post-allocation metal-resource corrections.

### Validation
- Added parameter export regression tests for both Brightway writers in fast
  and standard modes, plus extraction tests for scalar and record formats.
  All 54 writer and extraction tests passed.
- Added automated documentation checks for internal links, historical anchors,
  navigation order, Python example syntax, sector structure, generated reference
  tables and process diagrams. The updated documentation builds with Sphinx
  warnings treated as errors; representative pages were checked at desktop,
  tablet and phone widths.
- Added cache-expiry tests covering the 24-hour boundary, checkpoint reuse,
  concurrent startups, process termination, and dependency protection. All 91
  cache-cleanup, inventory-store, and database unit tests passed.
- Added a dataset-wise direct-metal comparison and an upstream path-screening
  tool. The IMAGE SSP2-L 2020 ecoinvent 3.11 cutoff comparison contains no
  unexplained before/after metal-input differences.
- The compiled update reduces the measured median metals-sector runtime versus
  the pre-fix implementation.

## [2.5.0]

### Breaking changes
- Removed direct access to the mutable `NewDatabase.database` list after
  initialization. Use `get_inventory_store()` for read-only inspection,
  `get_inventory_store(writable=True).transaction(...)` for controlled
  mutations, or `materialize_inventory()` at integration boundaries that
  require a real `list[dict]`.
- Replaced the historical pipe-delimited change-log workbook with structured
  change reports. `generate_change_report()` now returns
  `ChangeReportArtifacts` and writes a review-oriented Excel workbook plus an
  exhaustive Parquet audit file.

### Added
- Added the `InventoryStore` abstraction with immutable activity and exchange
  snapshots, atomic transactions, indexed queries, copy-on-write scenario
  forks, and explicit materialization. Both the compact production backend and
  the dictionary-backed legacy compatibility backend implement the same
  contract.
- Added versioned compact inventory checkpoints backed by typed Arrow data and
  checksummed metadata. Scenario stores can be reopened and streamed into
  exporters without retaining a complete Python object graph in memory.
- Added mandatory, read-only methodological validation during scenario updates
  and exports. Incremental sector contracts cover transformation scope,
  physical values, market composition, supplier links, and sector-specific
  expectations; exhaustive graph validation remains available through
  `NewDatabase.get_validation_report(exhaustive=True)`.
- Exposed immutable validation results and errors through
  `ValidationIssue`, `ValidationRuleResult`, `ValidationPhaseResult`,
  `ValidationReport`, and `PremiseValidationError`.
- Added structured V2 change reports with scenario and sector summaries,
  important numeric changes, market/proxy decisions, validation findings,
  methodology and provenance in Excel, with complete row-level differences in
  Parquet.
- Added `NewDatabase.update_and_write()` to update scenarios and immediately
  export them to Brightway without the former intermediate dump/reload cycle.
- Added reproducible profiling, output-equivalence, validation-performance,
  and validation-warning tools under `benchmarks/`, together with a dedicated
  validation-certification workflow.
- Reorganized the examples into 12 self-contained, numbered notebooks covering
  quickstarts, consequential scenarios, custom inputs, external scenarios,
  export formats, scenario arrays, matrix LCAs, incremental databases,
  reports, and score comparison.

### Changed
- Reworked scenario ownership, caching, proxy cloning, provider resolution,
  relinking, emissions scaling, checkpointing, and export preparation to reduce
  runtime and peak memory while preserving certified output equivalence.
- Streamed compact inventories directly to Brightway exporters and combined
  provider assignment with exporter validation to avoid redundant full-graph
  processing.
- Reused persisted scenario state across exports and retained a bounded
  in-memory handoff for single-scenario update-and-write workflows.
- Built diesel markets and their carbon-dioxide intensities from the dedicated
  IAM diesel-blend shares, including the consequential marginal blend, rather
  than generic production-volume shares.
- Added deterministic provenance for transformation scope, algorithms, IAM
  variables, configuration references, proxy choices, and geographic
  fallbacks.

### Fixed
- Normalized mobile and stationary battery-market supplier shares after IAM
  interpolation, preventing small rounding or interpolation residuals from
  producing markets whose inputs do not sum to one.
- Kept consequential diesel market suppliers and their calculated fossil
  carbon-dioxide intensity aligned with the same marginal diesel blend.
- Preserved strict semantic and exporter output equivalence across compact and
  legacy inventory backends while optimizing mutation and serialization paths.

### Documentation
- Added guides for the InventoryStore API, structured change reports, runtime
  and memory benchmarking, validation behavior, and the numbered example
  notebooks.
- Documented the migration from `NewDatabase.database`, explicit inventory
  materialization, validation-report inspection, and report artifact handling.

### Tests
- Added unit, differential, and integration coverage for inventory stores,
  transactions, checkpoints, migrations, provenance, validation contracts,
  change reports, fast exports, battery markets, marginal diesel mixes, and
  output equivalence.
- Added release certification for IAM years that require interpolation between
  available model time slices.

## [2.4.9.2]

### Added
- Databases exported to Brightway now carry scenario metadata in
  `bw2data.databases[name]`: `iam_model`, `pathway`, `representative_time`
  (ISO 8601), `ecoinvent_version`, `system_model`, `premise_version` and,
  if any, `external_scenarios`. Superstructure and scenario-array databases
  list their scenarios under `scenarios`.
- Added `NewDatabase.write_scenario_array_db_to_brightway` for modern
  Brightway. It writes one union database and one compressed `bw_processing`
  ZIP containing synchronized technosphere and biosphere arrays, ordered as
  `original` followed by the generated scenarios.
- Added `bw_processing >= 1.0` to the Brightway 2.5 Python and Conda
  dependencies.

### Changed
- Reused the superstructure preparation pipeline for scenario-array export,
  preserving existing superstructure CSV, Excel, and Feather behavior while
  applying the same loading, validation, duplicate aggregation, reporting, and
  cleanup to both export paths.
- Stored only changing matrix coordinates in deterministic sequential arrays;
  the written base database retains the `original` state when the ZIP is not
  loaded.

### Fixed
- Included matching production rows when changed self-consumption exchanges
  are netted into technosphere diagonals, preventing invalid or singular
  scenario matrices.

### Documentation
- Added a complete three-pathway IMAGE 2050 example for the
  `ecoinvent-3.12-cutoff` project to the examples notebook, loading guide,
  and README, including multi-activity scoring, base-database validation,
  synchronized scenario selection, and wraparound behavior.

### Tests
- Added unit and orchestration coverage for scenario ordering, values, indices,
  technosphere flips, biosphere placement, structural zeros, validation errors,
  atomic ZIP output, and production/self-consumption netting.
- Validated the export end to end with IMAGE SSP1-L, SSP2-M, and SSP3-H for
  2050, checking three activities against the original database and confirming
  deterministic scenario selection and wraparound.

## [2.4.9.1]

### Added
- Added a reproducible real-IAM validation example and supplier-level report
  for consequential marginal mixes. The reference calculation independently
  checks observation intervals, all six measurement methods, expanding and
  declining markets, normalization, and constrained-supplier exclusion.

### Changed
- Applied the `lead time` consequential argument as a mode selector:
  `False` uses the production-weighted market-average lead time, while `True`
  uses technology-specific observation intervals for myopic modelling.
- Expanded the consequential summary table with the lead-time mode, average
  lead time, range or duration, and effective market-average interval.

### Fixed
- Corrected short- and long-change observation windows for average and
  technology-specific lead times, kept perfect-foresight windows anchored to
  the demand year, and mapped out-of-range supplier years individually to the
  nearest available IAM year with an explicit warning.
- Added strict validation for consequential time, foresight, lead-time,
  replacement-rate, measurement-method, and weighted-slope arguments,
  including rejection of split-annual measurement with individual lead times.
- Corrected the squared interval term in the area-based capital-replacement
  calculation and removed the lifetime artefact from the legacy zero-range,
  zero-duration interval.
- Converted the constrained-supplier configuration to a proper YAML list and
  enforced exact-name loading, preventing `diesel` and `liquefied petroleum
  gas` from being excluded through substring matches.

### Documentation
- Clarified the distinction between lead time, duration, range, and foresight;
  documented the average and technology-specific interval equations, legacy
  fallback, measurement methods 0--5, validation rules, and effective-interval
  diagnostics.

### Tests
- Added focused regression coverage for lead-time modes, interval construction,
  perfect foresight, boundary handling, invalid configurations, all compatible
  measurement methods, area-based replacement, and exact constrained-supplier
  membership.
- Verified 11 IMAGE SSP1-M/WEU electricity mixes against an independent
  calculation, including both expanding and declining market branches.

## [2.4.9]

### Added
- Added an explicit three-layer heat-market architecture that distinguishes
  secondary/district heat supply from delivered heat for buildings and
  industry. The transformation now creates regional and World markets named
  `market for heat, secondary, district or industrial`,
  `market for heat, for buildings`, and
  `market for heat, district or industrial`.
- Added an expression-aware IAM heat-data loader. Heat mappings now declare
  their physical layer, energy basis, conversion rule, inventory proxy, and
  model-specific IAM aliases; aliases can be individual variables, sums, or
  signed linear expressions used to calculate residual supply.
- Added frozen, regionalized copies of legacy building and industrial heat
  supply compositions for explicitly unmapped residuals and for models without
  a secondary-supply split. These proxies preserve their pre-transformation
  composition and cannot be recursively relinked to the new markets.
- Added the additional inventories `heat production, electric boiler,
  industrial` and `heat production, nuclear cogeneration`. The latter links to
  the EPR inventory and represents 140-degree-Celsius cogenerated heat using
  exergy allocation.
- Added scenario heat diagnostics recording raw IAM volumes, conversion
  factors, delivered-heat volumes and shares, residual status, supplier
  fallbacks, and model-specific representation assumptions.
- Added heat-specific validation for finite and non-negative IAM values,
  normalized market inputs, duplicate secondary-heat links, conversion
  efficiencies, and direct or indirect cycles among generated heat datasets.
- Added a dedicated secondary-heat worksheet to the Excel scenario report.
- Added complete consequential lead-time and lifetime parameters for every
  mapped layered-heat technology and the frozen secondary-heat fallback.

### Changed
- Replaced the former mixed-purpose heat mapping with 49 explicit building,
  industrial, and secondary-supply technology categories for REMIND,
  REMIND-EU, IMAGE, GCAM, MESSAGE, and TIAM-UCL.
- Separated REMIND and REMIND-EU industrial end-use heat from secondary heat
  production. Industrial markets now use `FE|Industry|...` carrier demand,
  while `SE|Heat|...` variables form the secondary-supply market; biomass,
  coal, and gas non-CHP supply is calculated as the carrier total minus its
  explicitly reported CHP production.
- Aggregated IMAGE residential and commercial space- and water-heating series
  into the buildings layer and represented its unspecified secondary heat with
  a frozen legacy residual. GCAM now uses explicit building and industrial
  end-use series with a frozen secondary-supply fallback. MESSAGE uses its
  detailed end-use and secondary technologies, including electricity,
  geothermal, and nuclear heat. TIAM-UCL remains supply-only, including its
  CCS heat pathways, so only purchased district/industrial heat is redirected
  and on-site end-use fuel use remains unchanged.
- Kept mapped IAM heat volumes unnormalized until all final-energy carriers are
  converted to delivered heat. Combustion efficiencies, electric-boiler
  efficiencies, and heat-pump coefficients of performance are derived from the
  selected regional inventory suppliers before market shares are calculated.
- Regionalized mapped heat technologies and made supplier selection explicit:
  premise first uses the IAM region, then contained ecoinvent locations weighted
  by production volume, followed by `RoW` and global fallbacks. Regional fuel
  relinking and fossil/non-fossil carbon-dioxide recalculation continue to apply
  to the resulting heat-production activities.
- Applied average delivered-heat shares in cutoff databases and the existing
  marginal-mix calculation to each heat layer in consequential databases.
- Redirected exact legacy building heat families—including natural gas,
  biomethane, other-than-natural-gas, market-group, and Jakobsberg variants—to
  the regional buildings market. Exact district/industrial natural-gas,
  other-than-natural-gas, market-group, and chemical-steam inputs are redirected
  to the industrial end-use market, or directly to secondary heat for
  supply-only IAMs.
- Preserved exchange amounts during targeted heat relinking and retained legacy
  ecoinvent market datasets as inactive or specialized activities. Generated
  markets, frozen proxies, and specialized municipal-waste heat are excluded
  from the generic rewrite so the new hierarchy cannot rewrite itself.
- Made the heat update skip unavailable or all-zero layers cleanly and leave the
  database unchanged when an IAM scenario provides no mapped heat data.

### Fixed
- Included legacy building-heat market groups and natural-gas variants in the
  targeted heat relinking scope.
- Prevented generated end-use and secondary heat markets from being rewritten
  during legacy relinking, and excluded frozen legacy proxies from subsequent
  general relinking, eliminating recursive heat-market dependencies.
- Added strict handling of partial IAM heat layers and materially negative
  residual expressions instead of silently normalizing incomplete or invalid
  mixes; only negligible closure artefacts are clipped to zero.
- Improved delivered-heat conversion lookup for regional supplier aliases,
  including biomethane product names, cleft timber, and methanol pathways, and
  rejected missing or implausible conversion factors.

### Documentation
- Added a comprehensive heat transformation guide covering market architecture,
  per-model IAM coverage, conversion and residual rules, legacy relinking,
  and technology representation assumptions.

### Tests
- Added heat regression coverage for mapping schema and model selection, signed
  residual expressions, structural blanks and negative-value handling,
  delivered-heat conversions, regional supplier weighting and fallbacks,
  cutoff and consequential market construction, missing layers, frozen legacy
  composition, exact legacy-market relinking, and generated-market cycle
  detection.
- Added import and mapping tests for the industrial electric-boiler and nuclear
  cogeneration inventories, report tests for the secondary-heat worksheet, and
  a completeness test keeping consequential lead-time and lifetime labels
  synchronized with every mapped heat technology.

## [2.4.8]

### Added
- Mapped the IMAGE medium- and heavy-duty battery-electric truck energy-service
  and electricity variables to the 18 t and 40 t premise truck inventories.

### Changed
- Updated the bundled IAM scenario download source to Zenodo record 21790981.
- Translated premise's hyphenated IMAGE pathway names to the underscore-based
  filenames used by the new archive while retaining the existing public
  pathway names and local cache filenames, and accepted both naming conventions
  when loading local scenario files.

### Fixed
- Rescaled uncertainty parameters alongside corrected Swiss reservoir-water
  exchanges, preventing retained source-database lognormal distributions from
  sampling around the pre-correction water amount when
  `keep_source_db_uncertainty=True`.

### Tests
- Added regression coverage for uncertainty-aware hydropower water corrections,
  deterministic fallback from zero amounts, and activity/exchange filtering.
- Added regression coverage for the new scenario download URLs and IMAGE
  battery-electric truck mappings.

## [2.4.7]

### Fixed
- Excluded used-cooking-oil biodiesel with CCS from consequential diesel
  blends through the existing constrained-supplier marginal-mix mechanism,
  including consistent IAM variable, lead-time, and lifetime labels.
- Wrote cutoff fuel-market exchanges to waste-treatment suppliers with the
  waste-convention sign after share normalization, preventing unintended
  negative fuel burdens in liquid-fuel, gas, and hydrogen markets.

### Documentation
- Documented consequential constrained-fuel handling and cutoff treatment
  supplier sign conventions.

### Tests
- Added regression coverage for the used-cooking-oil consequential constraint
  and cutoff treatment-supplier sign handling.
- Refreshed deterministic GWP regression baselines across supported ecoinvent
  versions for the resulting fuel-supply-chain changes.
- Corrected the biomethane SMR+CCS inventory test to require its
  monoethanolamine input instead of methyldiethanolamine.
- Made the ecoinvent 3.12 cutoff superstructure smoke test select a registered
  GWP method across version-prefixed Brightway method tuples.

## [2.4.6]

### Added
- Added a CDR-mapped cement MEA capture-and-storage activity for 1 kg of
  non-fossil CO2 stored, including a `Carbon dioxide, in air` uptake and
  temporary IMAGE dummy production, electricity, and heat aliases.

### Changed
- Split CDR efficiency adjustment between electricity exchanges and heat/fuel
  exchanges using carrier-specific `energy_use_aliases` in
  `carbon_dioxide_removal.yaml`; material inputs and biosphere flows remain
  unchanged by this adjustment.
- Harmonized the wood BECCS, biomethane SMR+CCS, biomass fermentation CCS, and
  cement non-fossil CO2 capture inventories as host-excluding capture and
  storage modules with documented energy and modelling assumptions.

### Fixed
- Restored IMAGE CDR mapping compatibility with bundled SSP2-VLHO files by
  accepting legacy `Carbon Capture|...` aliases alongside the newer
  `Carbon Removal|...` aliases.
- Normalized the coastal enhanced-weathering inventory production exchange
  fields so fresh Excel imports no longer depend on cached formula values.
- Added missing import classifications and SimaPro categories for the new
  afforestation and hydrogen-heat DAC CDR activities.
- Corrected cement clinker fuel-efficiency adjustments so the original
  accounted kiln fuel demand includes inferred secondary-fuel energy represented
  by emissions but not by burdened technosphere fuel inputs.
- Applied cement kiln fuel reductions once to aggregate hard coal inputs and
  distributed the change proportionally across split hard-coal suppliers,
  avoiding over-reduction when several hard-coal exchanges are present.
- Updated fossil CO2 changes from the applied aggregate hard-coal energy change
  while leaving non-fossil CO2 unchanged outside CCS handling.
- Enforced practical accounted clinker fuel-demand floors of `3.1 GJ/t` for
  ordinary clinker production and `3.0 GJ/t` for efficient dry kiln
  technologies.

### Documentation
- Updated CDR, carbon-capture inventory, mapping, and FAQ documentation to
  reflect carrier-specific CDR energy scaling, host-excluding CDR capture
  modules, and the cement non-fossil CO2 CDR variant.
- Added detailed cement transformation documentation clarifying visible fuel
  inputs, inferred hidden secondary-fuel bookkeeping, practical lower bounds,
  hard-coal-only scaling, and fossil/non-fossil CO2 handling.
- Added dataset and exchange comments to transformed clinker inventories so
  exported databases explain original visible fuel energy, hidden secondary-fuel
  bookkeeping, new accounted fuel demand, hard-coal scaling, and CO2 handling.

### Tests
- Validated the CDR update against IMAGE SSP2-VLHO, REMIND SSP3-rollBack,
  TIAM-UCL SSP2-RCP19, and MESSAGE SSP2-L scenarios, including CDR market
  shares and carrier-specific energy-adjustment lower bounds.
- Added regression coverage for CDR electricity vs heat/fuel efficiency
  adjustment, harmonized CDR inventory assumptions, and the IMAGE cement
  non-fossil CDR activity mapping.
- Added cement regression coverage for split hard-coal inputs, clinker fuel
  demand floors, non-negative hard-coal scaling, and the new dataset/exchange
  comment surface.

## [2.4.5]

### Fixed
- Filled missing activity classifications on the fast Brightway export path used after `NewDatabase.update()`, keeping classification metadata consistent with non-updated exports (`#293`).
- Corrected the CPC classification for the PEM fuel-cell system assembly inventory from `33370: Fuel oils n.e.c.` to `46410: Primary cells and primary batteries`.
- Derived `World` GAINS hot-pollutant scaling factors from global absolute emissions so `World` datasets receive an emissions-weighted correction during the emissions update (`#285`).
- Added non-degenerate uncertainty ranges to PV efficiency records whose minimum, mean, and maximum values were identical, preventing invalid triangular uncertainty parameters in Monte Carlo calculations.
- Normalized no-uncertainty exchange records during Brightway exports so `loc` follows the current `amount` and stale uncertainty bounds are dropped, preventing Brightway Monte Carlo from reading outdated deterministic values in generated scenario databases.
- Preserved secondary metal supply shares in newly created metals markets by copying secondary technosphere inputs from the source ecoinvent metal market instead of relying on the static secondary-route mapping file.
- Corrected the palladium entry in the legacy secondary metal supply activity mapping.
- Corrected the oxyfuel cement carbon-capture oxygen demand in `lci-carbon-capture.xlsx` using CEMCAP D4.6 Table 6.1, reducing the input from a stoichiometric estimate to `0.313131313 kg O2/kg CO2 captured` and documenting the source in the inventory.

### Tests
- Added regression coverage for fast Brightway export classification filling.
- Added regression coverage for no-uncertainty exchange normalization in Brightway 2 and Brightway 2.5 exports.
- Added regression coverage for `World` hot-pollutant emission scaling.
- Added metals regression coverage for source-market secondary supply extraction, fallback reference-product lookup, and cutoff/consequential behavior.

## [2.4.4]

### Fixed
- Fixed hard kernel crashes on some Windows environments when reading Excel inventory workbooks or generating Excel reports by disabling openpyxl's lxml backend by default on Windows.
- Declared `openpyxl` as an explicit dependency and constrained Windows pip installs and conda package builds to avoid the problematic `lxml` 6.x Excel/XML stack.
- Treated unregistered transformed dataset locations as major validation issues while allowing superstructure exports to validate IAM regions contributed by all merged scenarios, including IMAGE's `JAP` region.
- Replaced silent electricity fuel-efficiency warnings with hard failures when fuel filters or fuel inputs cannot be identified, and added missing green wood-chip fuel aliases for biomass and co-firing power technologies.

### Tests
- Refreshed LCIA regression reference scores for ecoinvent 3.8 and 3.9.1 cutoff test databases.
- Added focused regression tests for prefixed LCIA method resolution, superstructure region validation, and biomass fuel-filter detection.

## [2.4.3]

### Changed
- Reworked metals post-allocation correction to use a data-driven procedure instead of static per-version YAML correction tables. The correction now identifies in-ground resource flows from activity reference products, clears co-mined carrier flows, sets pure target metal products to `1 kg`, applies explicit content factors for known intermediates, and handles version-specific biosphere flow names.
- Removed obsolete metals post-allocation correction YAML files for ecoinvent `3.10`, `3.11`, and `3.12`.
- Improved default inventory cache rebuild performance by applying packaged migration replacement rules in memory instead of writing temporary Brightway migration objects to the project datastore.
- Added indexed product lookups for imported and source datasets so default-inventory product-field correction no longer repeatedly scans the full source database.
- Refreshed the development test notebook.

### Fixed
- Fixed consequential inventory gap filling so market-name toggles are only applied to actual market-name prefixes, avoiding rewrites of embedded phrases such as `generic market for heat` to nonexistent providers.
- Fixed consequential municipal-waste-heat blacklist replacements to point to available heat-for-reuse markets, allowing CDR regionalization to run when the cement update is omitted.
- Added missing consequential leadtime and lifetime aliases for kerosene used by synthetic-fuel mappings.

### Documentation
- Updated transformation documentation to describe the new metals post-allocation correction logic.

### Tests
- Added focused metals post-allocation correction tests covering target matching, carrier clearing, missing target-resource insertion, and version-specific flow aliases.
- Added LCIA regression fixtures and a regression test module.
- Expanded default-inventory import tests for in-memory migration application and indexed lookup behavior.
- Updated process tests across supported ecoinvent versions and system models for the revised metals correction behavior.

## [2.4.1]

### Fixed
- Preserved full non-empty activity and exchange metadata on the fast Brightway export path, so exported databases retain the same metadata fields that Premise keeps in its temporary scenario caches instead of dropping exchange browsing information such as `name`, `product`, `location`, `unit`, comments, and other cached metadata.

## [2.4.0]

### Changed
- Refreshed solar PV module efficiency assumptions in `premise/data/renewables/efficiency_solar_PV.csv` using updated literature, recent record-module benchmarks, and tandem-module roadmap projections.
- Added new PV efficiency anchor years (`2025`, `2027`, `2030`, `2035`) and a dedicated `perovskite-Si tandem` trajectory for advanced future scenarios.
- Expanded the PV efficiency reference table with traceability metadata (`source`, `metric_level`, `maturity`, `basis`, `use_for_projection`, `review_notes`).
- Expanded GCAM variable coverage across final energy, fuels, electricity, and heat mappings, including additional building, cement, CDR, transport, and biofuel aliases.
- Updated GCAM regional mapping assets and topology alignment, including explicit `Ukraine` coverage and revised GCAM biofuel/climate region mappings.
- Reduced cold-cache memory pressure in `NewDatabase()` by extracting Brightway source databases into a more compact in-memory representation and clearing importer-side cached state after inventory imports.
- Reworked the Brightway 2.5 export path to write processed arrays and database rows directly, substantially reducing `write_db_to_brightway()` runtime and peak memory usage on large scenario exports.
- Restored standard Brightway database behavior on the fast export path, including searchable activity rows and normal exchange browsing without requiring `import premise` first.
- Streamed Brightway source-database extraction during cold `NewDatabase()` initialization to avoid queryset caching overhead and reduce cold-start RSS.

### Fixed
- Improved IAM normalization for models that do not provide an exact 2020 datapoint by falling back to the nearest available year (notably relevant for GCAM inputs and emissions factors).
- Moved end-of-pipe emissions updates to the end of the `NewDatabase.update()` workflow to avoid ordering issues (issue `#285`).
- Improved electricity validation diagnostics by logging dropped electricity shares and missing supplier technologies when market shares do not sum correctly.
- Normalized the cold-cache `NewDatabase.update()` path so the first scenario reloads the cached source-database representation instead of keeping a special cache-miss in-memory form.
- Ensured fast Brightway exports set activity process types so exported databases open correctly in downstream Brightway tools such as Activity Browser.
- Fixed migrated default-inventory placeholders with `replacement ...` metadata so one-to-many ecoinvent migration disaggregations (for example `market for coke` and `market for hard coal` in steel inventories) no longer duplicate the original exchange amount across every split target during gap filling.

### Documentation
- Updated the transformation documentation for photovoltaic module efficiency assumptions and added a plot summarizing the trajectories used in `premise`.

- Applied formatting cleanup in `premise/export.py`.


## [2.3.9]

- Allows creating a Simapro or OpenLCA-compatible database without needing a Brightway project or Biosphere database.
 
## [2.3.8]

- Added new version of IMAGE scenarios.

## [2.3.7]

Changes in this section summarize work since tag `v.2.3.6` (including current local branch updates).

### Added
- Added MESSAGE scenarios.
- Region-to-feedstock mapping files for biofuels:
  - `premise/iam_variables_mapping/iam_region_to_biodiesel_feedstock.yaml`
  - `premise/iam_variables_mapping/iam_region_to_bioethanol_feedstock.yaml`
- Metals post-allocation correction files for newer ecoinvent versions:
  - `premise/data/metals/post-allocation_correction/corrections_311.yaml`
  - `premise/data/metals/post-allocation_correction/corrections_312.yaml`

### Changed
- Expanded fuel regionalization, including higher-level fuel activities.
- Expanded biomass supply-chain regionalization.
- Updated IAM variable mappings across sectors (final energy, fuels, heat, transport, electricity, steel, CDR).
- Updated GCAM topology and related mapping assets.
- Updated Brightway export/import integration (`premise/brightway2.py`, `premise/brightway25.py`).
- Updated inventory assets:
  - `premise/data/additional_inventories/lci-biofuels.xlsx`
  - `premise/data/additional_inventories/lci-final-energy.xlsx`
  - `premise/data/additional_inventories/lci-pass_cars.xlsx`
- Updated SimaPro category and import classification mappings.

### Fixed
- Multiple MESSAGE mapping fixes (fuels, final energy, industrial heat).
- Duplicate regionalization / duplicate dataset creation issue.
- Improved missing-file error messages.
- Unit normalization for IAM inputs provided in `PJ/yr` (conversion to `EJ/yr`).
- Updated NOx and PM2.5 emission factors for diesel passenger cars.
- Reintroduced `SSP2-Base` as an accepted scenario.

### Data cleanup
- Removed obsolete fuel config files:
  - `premise/data/fuels/fuel_efficiency_parameters.yml`
  - `premise/data/fuels/fuel_markets.yml`
  - `premise/data/fuels/hydrogen_supply_losses.yml`
  - `premise/data/fuels/supply_chain_scenarios.yml`
- Renamed metals correction file:
  - `premise/data/metals/post-allocation_correction/corrections.yaml`
  - to `premise/data/metals/post-allocation_correction/corrections_310.yaml`

### Documentation
- Updated `README.md`, multiple docs pages, and example notebooks.

## [2.3.6] - 2026-01-29

### Changed
- Maintenance/formatting release.

### Fixed
- Fixed issue preventing regionalization of CDR and fuel supply chains.

### Other
- Temporarily removed `SSP2-Base` from `SUPPORTED_PATHWAYS`.

## [2.3.5] - 2026-01-29

### Fixed
- Validation robustness improvements (including missing-key handling).
- Compatibility fixes for `wurst` and pandas.
- UTF-8 decoding fix for migration JSON files.
- Security and dependency vulnerability fixes.

### Documentation
- Updated docs, examples, and notebooks.

## [2.3.4] - 2026-01-06

### Changed
- Added ecoinvent `3.12` compatibility and updated default ecoinvent version.
- Updated REMIND scenarios to `3.5.2`.
- Improved migration system using `ecoinvent_migrate`.
- Added headers to A and B matrix CSV exports for datapackage/raw matrix export paths.
- Updated PV inventories and diesel/biodiesel/methanol ship SOx/PM factors.
- Improved mapping generation robustness when candidate datasets are missing.
- Extended country-specific PV electricity inventories from 33 to 171 countries.

### Fixed
- Fixes in `external.py` key access.
- Fixed biomass-market linking to synthetic gas / methanol chains.
- Prevented negative period-weighted electricity mix shares from being used.
- Preserved existing dataset comments when appending new comments.
- Fixed an error in PV farm transformer inventories (copper amount overestimated by a factor of 10).
- Fixed unspecified production volume issue in country-specific PV electricity inventories.

## [2.3.3] - 2025-12-02

### Added
- Added geo-coverage information in dataset comments.
- Added/extended classifications in export paths.

### Changed
- Updated REMIND fuel variables and notebooks.

### Fixed
- Fixed missing world electricity market.
- Fixed biosphere-name validation in `PathwaysDataPackage`.
- Fixed electricity validation and lower-casing of dataset keys.
- Fixed openpyxl `pd.NA` handling by passing `None`.

## [2.3.2] - 2025-11-16

### Added
- Added classifications to datapackages.
- Added README accessibility tests and alt text improvements.
- Added additional module documentation and typing/documentation improvements.

### Changed
- Significant MESSAGE mapping expansion/updates for heat, fuels, final energy, biomass, steel, cement, carbon removal, and PV.
- Improved report generation and SimaPro export behavior.
- Updated migration map and docs/tests.

### Fixed
- Fixed tests and type-related edge cases.
- Added bypass for metals validation in consequential mode where marginal/average shares diverge.
- Connected biomass market to biogas and ethanol production.
- Renamed biomass market to `market for lignocellulosic biomass, used as fuel`.

## [2.3.1] - 2025-10-22

### Added
- Added GCAM variables, tests, and documentation.
- Added accessibility scanning in CI and improved datapackage variable export serialization.

### Changed
- Updated Python requirement metadata.
- Updated notebooks and docs.

### Fixed
- Fixed low-temperature DAC end-of-life dataset issue.
- Cement mapping mask updates (`average`) and minor test/doc fixes.

## [2.3.0] - 2025-09-30

### Added
- Updated/additional IAM scenario support: REMIND v3.5, IMAGE v3.4, REMIND-EU, GCAM.
- Major sector updates:
  - Transport (shipping, rail, road)
  - Shipping inventories for marine oil, ammonia, methanol, and hydrogen powertrains
  - Rail inventories for additional rail technologies
  - Road inventories for ICEV/BEV/FCEV road technologies
  - Carbon dioxide removal mixes
  - Metals intensity updates
  - Mining waste pathway updates
  - Heat mixes (residential/industrial)
  - Battery mix and energy-density evolution
- Additional technology representation for primary steel routes.
- Regionalization of biomass-producing forestry activities.
- Added `PathwaysDataPackage` export workflow.

### Changed
- Broadened scenario and sector coverage for prospective database transformation.
