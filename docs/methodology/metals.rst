Metals
========

.. contents:: On this page
   :local:
   :depth: 1

.. raw:: html

   <span id="key-outputs"></span>

Scope and outputs
-------------------

The ``metals`` update changes selected direct material inputs in energy and
transport technologies, corrects specified resource-allocation flows, and
builds metal supply markets. It operates across different activity units;
material coefficients require explicit conversions to each reference product.
For mining and concentrate datasets, corrected resource flows describe
:ref:`resource attribution, rather than the full physical composition of the
product <metals-resource-attribution>`.

.. figure:: /_static/process-diagrams/metals.svg
   :class: process-diagram
   :alt: Metal supply and direct material inputs: Create metal supply markets; Apply in-ground resource allocation rules; Set mapped direct material inputs; Relink consumers and check.
   :align: center

Inputs and applicability
--------------------------

External material-intensity data, conversion rules and preservation policies
are stored under ``premise/data/metals``. Additional metal inventories and
production-share inputs supply market construction. These assumptions are
not automatically IAM metal-demand projections. Use ``ndb.update("metals")``
in the default sequence to retain the intended interactions with PV and other
technology updates.

Data collection and processing
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Material-intensity distributions are compiled from published literature.
From these observations, `metals_db.csv <https://github.com/polca/premise/blob/76dbf845ef73bb765024dda1143960a24964a5fe/premise/data/metals/metals_db.csv>`_ is created,
which *premise* uses to update the material intensities for each technology.

The mapping file that associates metal intensities with datasets to be
updated can be found in `activities_mapping.yml <https://github.com/polca/premise/blob/76dbf845ef73bb765024dda1143960a24964a5fe/premise/data/metals/activities_mapping.yml>`_.

To convert the units in `metals_db.csv <https://github.com/polca/premise/blob/76dbf845ef73bb765024dda1143960a24964a5fe/premise/data/metals/metals_db.csv>`_
to the units used in ecoinvent (e.g., converting [kg metal/kW] to [kg metal/kg battery]), *premise* uses
the conversion factors in `technology_conversion_factors.yaml <https://github.com/polca/premise/blob/76dbf845ef73bb765024dda1143960a24964a5fe/premise/data/metals/technology_conversion_factors.yaml>`_.

Finally, *premise* uses `metal_products.yaml <https://github.com/polca/premise/blob/76dbf845ef73bb765024dda1143960a24964a5fe/premise/data/metals/metal_products.yaml>`_
to select the target activity, metal product and compound conversion. Each rule
has a stable identifier which is included in the structured change report.

Transformation
----------------

Premise builds metal markets and applies the configured in-ground resource
allocation rules before updating direct material inputs and relinking.
Material intensities are interpolated within each metal/technology pair's
supported year range. Outside that range, the source input is preserved and
a decision records the temporal restriction (``year_outside_support`` for
individual rules, ``design_incomplete`` for a matched design).
A 2020-only aluminium observation does not become a 2050 projection because
neodymium has a 2050 observation. Each applied direct material amount uses the
configured activity-unit conversion and compound/content factor.

PEM electrolysers use a paired iridium/platinum loading assumption, and SOEC
stacks use a matched yttrium/zirconium/cerium oxide design. These rules change
the relevant material inputs together. Their reference designs, future
assumptions and remaining gaps are described in :ref:`metals-pem-reference`
and :ref:`metals-soec-reference`. The iridium supplier is documented under
:ref:`metals-iridium-supply`.

Material preservation and conversion
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~


The six IEA PVPS 2026 silicon-cell names (20 geographic variants) have explicit
``preserve_source`` policies. Their source metallization pastes and other
components already include metals. Generic capacity-based material overlays
must not be applied directly to a square metre of cell. Preservation affects
these direct overrides; background scenario updates remain active.

For material updates not covered by a preservation policy, an explicit
conversion factor and matching activity unit are required. Missing conversions
stop the material update plan before application instead of defaulting to one.
The loader retains the intensity unit and checks it against the conversion.
Missing metal/technology pairs remain missing; they are not converted to zero.
A specified zero range removes the corresponding direct input. Every compiled
rule records an applied or preserved outcome, including unavailable intensities.

The a-Si laminate inventory describes a 2.3 m² ASR128 laminate rated at 128 Wp.
Its reference output is one square metre, so kg/MW intensities use
``128 / 2.3 / 1,000,000 = 0.00005565217391304348 MW/m²``. For example,
the 2050 indium median of 0.357 kg/MW gives 19.87 mg/m², or 45.70 mg per
2.3 m² laminate. The conversion uses the source inventory's rated module
capacity. Germanium overlays still require a reviewed supply inventory;
correcting the area conversion does not establish that supply boundary.

The First Solar Series 6 conversion uses a 445 Wp FS-6445 module over 2.47 m²,
as specified in the `manufacturer's October 2021 datasheet, page 2
<https://www.firstsolar.com/-/media/First-Solar/Technical-Documents/Series-6-Datasheets/Series-6-Datasheet.pdf>`__.
This gives ``445 / 2.47 / 1,000,000 = 0.00018016194331983804 MW/m²``.
The CdTe material mapping continues to exclude Series models. The corrected
conversion is available for explicit use; it does not activate those overlays.

The excluded Series 4 reference similarly uses the 115 Wp FS-4115-3 module
over 0.72 m²: ``115 / 0.72 / 1,000,000 = 0.00015972222222222223 MW/m²``.
The rating and area come from the `manufacturer's September 2018 datasheet,
page 2 <https://www.firstsolar.com/-/media/First-Solar/Technical-Documents/Series-4-Datasheets/Series-4V3-Module-Datasheet.pdf>`__.

EV intensities in the runtime CSV are in kg metal/kg motor. The three motor
activities therefore use a conversion of one, rather than 0.1 MW/53 kg.
For example, the 2020 aluminium intensity is 0.2252697267 kg/kg motor.

The EV mapping selects the vehicle-motor and electric-scooter production
families. The asynchronous rail traction motor has its own engineering
composition and is outside this road-vehicle mapping. Its production name
must not trigger a generic EV material overlay or require a road-motor
conversion merely because it starts with ``electric motor production``.

The PEMFC mapping selects the production and reference-product names of the
configured 1 kWe proton-exchange-membrane fuel-cell stack. Its conversion is
0.001 MW per stack. Adhesive films, membranes, system assemblies and other
activities mentioning fuel cells or PEM are outside this stack-level mapping.

The AEL and HTEL mappings likewise select the configured 1 MWe AEC and SOEC
stack activities and reference products. Both conversions are one MW per
stack. Motor-drive assemblies, balance-of-plant equipment and glass seals
retain their own inventories rather than receiving stack-level intensities.

The c-Si mapping requires a silicon-cell reference product as well as a
matching activity name. Substrate-preparation services and scrap co-products
therefore do not receive cell-level material intensities.

Unit compatibility alone does not establish component scope. The EV summary
includes whole-vehicle observations from Cullbrand and Magnusson's
`The Use of Potentially Critical Materials in Passenger Cars
<https://odr.chalmers.se/items/0926d689-2b39-4acf-950d-673f8d6660b7>`_,
Table 8 (printed pages 33–34). Its 6256.55 g lithium total belongs to a hybrid
car, predominantly its battery. Dividing by a 53 kg motor reproduces the CSV's
0.1180481 kg/kg; it does not turn this into a motor composition.

Rules using these mixed-scope EV summaries now have an explicit
``preserve_reason`` and leave source inputs intact, at every year. The
unverified scandium component boundary is also preserved. The shared boron and
neodymium magnet rules are preserved: their 53/1.98 conversion belongs to one
reference motor and cannot be imposed on the shared magnet supplier. These
decisions remain in the change report; rules are not silently removed.
Component-resolved observations and distinct suppliers are needed to re-enable
these overlays. Battery rules remain separate; motor lithium is not moved to
a battery without a validated battery composition and functional unit.

The shared passenger-car engine is explicitly preserved. Its competing Pt/Pd
factors, 1/0.260129659643436 and 1/0.3051750380517504, derive from the petrol
and diesel car engine inputs respectively in ecoinvent 3.12. Both vehicles use
the same engine provider, so a global overwrite cannot satisfy both mass bases.
Separate component inventories are needed before applying these vehicle-level
intensities to the engine. Other overlapping rules that write the same activity
and input product are rejected before material updates begin.

The ``set_direct_amount`` operation sets a configured direct technosphere
input. It does not claim to set the total metal content of the complete supply
chain. An activity policy preserves the original material structure of
``EPR construction`` because this inventory already contains material-intensive
components. Full supply-chain metal demand can help screen for overlaps, but it
also includes energy, transport, mining and infrastructure and must not be
subtracted automatically.

.. raw:: html

   <span id="material-rules-and-validation"></span>

.. _metals-resource-attribution:

Post-allocation correction
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

This correction applies to attributional databases only. Consequential
databases retain their source resource exchanges and substitution credits.
Applying an economic-allocation correction there can both add extraction at
refining and remove resource burdens associated with displaced coproducts.
These operations conflict with the source model's substitution convention; see
ecoinvent's `system-model documentation <https://support.ecoinvent.org/system-models>`_.

Several metals can be extracted from the same ore. In ecoinvent's attributional
models, economic allocation generally shares the inputs and emissions of a
process between its valuable products. The metal resource flows assigned to
one product therefore need not match the metals physically contained in it.

The *premise* correction changes how metal extraction is attributed: its aim is
to assign extraction of each element to the supply chain of the corresponding
metal product. Other inputs and emissions keep their existing allocation under
this correction. This is a resource-attribution convention, as discussed by
`Berger <https://doi.org/10.1007/s11367-020-01737-5>`__ et al. (2020). It does
not reconstruct a complete physical balance for every stage of production.

What a zero resource flow means
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

An elementary resource flow records extraction from the environment attributed
to a product. It is different from a product property, such as the gold content
of a concentrate. **Setting a resource flow to zero does not mean that the
element is physically absent from the product.** It also does not mean that
the element has already been separated or that no extraction took place.

For example, consider ``copper mine operation and beneficiation, sulfide ore``
with the reference product ``copper concentrate, sulfide ore``. Where Gold and
Tellurium resource exchanges are present, the correction sets them to zero
because they are not the target metal of this copper product. This happens at
the mining and beneficiation dataset, without waiting for smelting or later
separation. The concentrate output and its downstream processing inputs are
unchanged by this correction. Gold and tellurium can therefore still be
physically present in the concentrate despite their zero direct resource flows.

Using mining and concentrate datasets directly
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The correction is intended to support resource accounting for metal products
through their supply chains. It does not give every intermediate a complete
record of all the elements physically extracted with it. If a study ends at
the mine or uses a concentrate directly, its corrected resource results must
be read with this distinction in mind. They can omit co-mined elements that
remain in that intermediate. This also affects resource impact indicators
calculated from those flows.

For questions about the physical composition of a concentrate or all metals
removed from the ground at a mine, use product properties and process-specific
material balances, including losses to tailings and other outputs. Neither
the corrected elementary flows nor the original economically allocated flows
alone establish that physical balance. A dataset can still be used under its
stated allocation convention, but its zero resource flows must not be read as
zero metal content or zero physical co-extraction.

The detailed content factors and process-specific rules are listed under
:ref:`metals-resource-recipes`.

Runtime configuration
~~~~~~~~~~~~~~~~~~~~~~~

``premise/data/metals/metal_products.yaml`` is the authoritative material-rule
file. ``technology_conversion_factors.yaml`` contains activity unit conversion
factors. Invalid selectors, factors or allocation groups stop the update before
material amounts are applied.

``set_direct_amount`` replaces matching direct technosphere inputs. Biosphere
exchanges are never selected by this operation. Providers are matched by exact
name and reference product, with the location preference ``World``, ``GLO``,
then ``RoW``. If no configured provider exists, the rule is skipped and a
validation warning and the reason for the choice are recorded.

For ecoinvent 3.11 and 3.12, the gallium rule selects
``gallium, high-grade`` for the configured semiconductor-grade application.
Provider name and reference product must match the source database version.

Markets and downstream links
------------------------------

For cut-off markets, eligible secondary-supply exchanges are copied from an
existing source market when their positive total does not exceed one. Primary
supply fills the remaining share; transport additions are weighted by that
primary share. Without usable secondary inputs the market uses primary supply
only. Consequential markets retain their source marginal suppliers: historical
average country shares are not evidence of future marginal supply. If a configured
primary route is unavailable, the entire source market is preserved and the
missing route is recorded; the available routes are not renormalized silently.
Regional proxies retain existing suppliers and use a recorded geographical
fallback when needed. Unresolved or duplicate final suppliers raise an error.

All positive producer shares are retained, including shares below one percent.
Freight comes from the matching kilogram market in the source inventory.
The transformation prefers GLO and uses RoW if there is no GLO market.
It retains the freight services, their locations and their tonne-kilometres
per kilogram of reference output. It scales these amounts once by the
primary fraction. For example, a profile with 2 tonne-km per kg contributes
1.5 tonne-km when primary suppliers provide 0.75 kg. A change in production
geography alone leaves these freight intensities unchanged.

The market and its freight providers must resolve unambiguously. If the
profile is absent or incomplete, the original market is preserved before
creating proxies. Negative or non-finite freight inputs are invalid. For
germanium concentrate supplied by zinc mine operation, a missing source
market permits the GLO zinc concentrate freight profile as a co-product
proxy. This exception transfers only freight. Germanium retains its own
production geography. A matching germanium market always takes priority.
The market comment and applied shares identify the freight source.

Mining and refining markets creation
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

*premise* builds global supply markets for several mined and refined metals.
In these markets, the contribution of different mining and refining regions corresponds
to their *current* market shares. Following this approach, the supply from different
regions for a specific metal will be directly proportional to the country-level
contributions to the global market. These shares are derived from various sources,
mainly `BGS <https://www2.bgs.ac.uk/mineralsuk/statistics/worldStatistics.html>`_
and `USGS <https://doi.org/10.3133/mcs2023>`_, in addition to data from
`van den Brink <https://doi.org/10.1016/j.resconrec.2022.106586>`__ et al. (2022) for Antimony refining.
For certain markets where data was available, *premise* incorporates projections
from `BNEF <https://about.bnef.com/>`_ regarding the development of future mining and refining projects to
forecast the market shares' evolution up to 2030.

Replacement markets use the years declared in this inventory source (currently
2020–2030). Interpolation uses the actual year labels, and years after the last
observation hold the final shares (currently the 2030 shares). Years before the
first observation preserve source markets. A replacement is also skipped when
any positive primary route lacks a supplier or transport coverage. Zero-share
routes do not require a production provider.

The global supply markets for mined and refined metals use the configured
mining and refining production-share series. The linked CLIC records below
describe their supplying process inventories.

Trade data for diagnostic comparisons
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The notebook in ``premise/data/metals`` rebuilds ``transport_markets_data.csv``
from the `UNCTAD trade and transport data <https://unctadstat.unctad.org/datacentre/dataviewer/US.TransportCosts>`_.
For each reporting economy, HS heading and year, the calculation uses the
World destination once. Regional groups overlap the individual destinations.
The denominator is the four-mode subtotal, which already accounts for goods
using multiple modes. The numerator is the pooled transport work of each
mode. Years of observation are reported separately. The coverage column gives
the fraction of total export mass represented by the subtotal. Individual
mode fractions can sum to more than one. Multiple labels for a single heading
represent alternative proxies and must not be added together.

Export routes omit domestic supply, some modes have little coverage and even
bilateral observations can imply implausible distances. This table is for
diagnostics only. Market creation does not read it.

Assumptions and limitations
-----------------------------

Direct metal inputs and total supply-chain metal requirements are different
quantities. Source-preservation policies prevent specified overlays; they do
not freeze upstream suppliers. Unknown ore/compound content and unavailable
providers have the fallback behavior documented below. A corrected resource
mass balance is not an independent validation of the whole mining inventory.
Unverified EV component overlays are now preserved as described above.
In particular, these fixes do not supply a dynamic scrap-stock model, future
ore-grade or recovery-yield projections, endogenous metal demand, or marginal
supplier projections for consequential modelling. Preserving source data
prevents unsupported overrides; it does not make inherited inventories current
or establish the physical feasibility of a future scenario.

The scenario mapping at ``mapping["metals"]["methodology"]`` records these
limitations and decision counts. ``material decisions``, ``market diagnostics``
and ``resource diagnostics`` give activity-level evidence. Passing numerical
validation does not mean that all configured markets or materials were updated.
For example, a 2050 build uses the final available mining shares for markets
whose series end in 2030, unless a supplier or transport coverage gap preserves
the source market. Material-intensity overlays have their own year-support rules.

Market-preservation warnings for years before mining-share support are grouped by
requested year and source-year range. Years after the final share observation use
the final mining shares and do not produce an unsupported-year warning. Each
summary gives the number of preserved products;
its ``actual.market_decisions`` field in the validation certificate retains every
original product-level diagnostic. The rule's checked-object count remains the
number of affected markets. Other preservation reasons remain separate
diagnostics. This grouping changes reporting; pre-support source preservation and
other source-market preservation reasons remain explicit.

Removing the remaining methodological barriers requires independently sourced
inputs: component bills of materials; grades and recovery yields with consistent
allocation boundaries; stocks, lifetimes, collection and recycling losses; and
scenario-specific mining capacities and marginal supplier choices. These need
sensitivity analysis and external validation, not calibration of RELICS scores
to 1 kg/kg. Zinc's explicit attribution boundary remains a convention.

RELICS indicators can compare extraction by element in kg per functional unit
alongside climate change. They should be reported separately by element and
with biosphere-mapping coverage. They do not measure scarcity, supply risk,
installed metal content or the plausibility of a future supply scenario.

.. raw:: html

   <span id="dataset-wise-comparison"></span>

Worked example and checks
---------------------------

For an illustrative intensity of 2 kg metal/kW and a mapped 3 kW reference
installation, the intended direct input is 6 kg only if the rule and activity
unit authorize that conversion. A square metre of PV cell cannot use this
capacity conversion by default. Inspect ``Key Changes`` for direct amounts
and ``Methodology`` for applied or preserved rule IDs. Check background metal
demand separately to avoid double counting component inventories.

Sources and inventory details
-------------------------------

Inventories
~~~~~~~~~~~~~

*premise* provides inventories for the following metals:

* `cobalt metal production, from copper mining, via electrolysis, economic allocation (CN) <https://clic.psi.ch/datasets/cobalt-metal-production-from-copper-mining-via-electrolysis-economic-allocation/>`__; `cobalt sulfate production, from copper mining, economic allocation (CN) <https://clic.psi.ch/datasets/cobalt-sulfate-production-from-copper-mining-economic-allocation/>`__.
* Germanium co-production, as a co-product from zinc mine operation, based on the unallocated dataset in ecoinvent.
* `natural graphite production, coated (CN) <https://clic.psi.ch/datasets/natural-graphite-production-coated/>`__; `synthetic graphite production (CN) <https://clic.psi.ch/datasets/synthetic-graphite-production/>`__.
* Iridium: the South African supply uses the independently constructed,
  Argonne-derived economic-allocation proxy shared with CLIC, declared against
  ecoinvent 3.12. The remaining legacy PGM recipes retain their source model.
* `market for lithium carbonate, battery grade (GLO) <https://clic.psi.ch/datasets/market-for-lithium-carbonate-battery-grade/>`__; `market for lithium hydroxide, battery grade (GLO) <https://clic.psi.ch/datasets/market-for-lithium-hydroxide-battery-grade/>`__.
* Rhenium co-production, as a co-product from copper mine operation, based on the unallocated dataset in ecoinvent.
* Legacy platinum-group metal supplies, as a co-product from PGM mine operation, based on the unallocated dataset in ecoinvent.
* and `vanadium pentoxide production (ZA) <https://clic.psi.ch/datasets/vanadium-pentoxide-production/>`__; `vanadium pentoxide and unalloyed steel production (CN) <https://clic.psi.ch/datasets/vanadium-pentoxide-and-unalloyed-steel-production/>`__.

The published inventories are available in the `CLIC inventory catalogue <https://clic.psi.ch/browse/>`__.


EPR construction
~~~~~~~~~~~~~~~~~~

EPR construction and the specified silicon-cell activities keep their direct
source material structure. Their components already carry material inputs;
Premise does not apply the generic plant- or capacity-level metal additions
to these activities. Upstream suppliers can still change.

.. raw:: html

   <span id="source-inventories-graphite"></span>


.. _metals-iridium-supply:

PEM iridium supply
~~~~~~~~~~~~~~~~~~~~~

**CLIC dataset pages:** `iridium production, economic allocation, proxy <https://clic.psi.ch/datasets/iridium-production-economic-allocation-proxy/>`__.

The ``pemel-iridium-iridium`` rule requests ``market for iridium``. Market
creation can be skipped because a matching freight profile is absent or the
mining-share series does not cover the requested year. A supported
material-intensity series can still be applied through the fallback below.

The rule declares ``existing_provider_fallback`` for
`iridium production, economic allocation, proxy <https://clic.psi.ch/datasets/iridium-production-economic-allocation-proxy/>`__ producing ``iridium``.
This independently constructed South African reference is the
`iridium economic-allocation proxy on CLIC <https://clic.psi.ch/datasets/iridium-production-economic-allocation-proxy/>`__. It replaces the
legacy South African iridium recipe obtained by rescaling ecoinvent's platinum
inventory. It is not a native ecoinvent iridium market. When the requested
market is absent, retain that
same supplier and geography instead of constructing a new mix. A valid
configured market remains preferred when available.

The fallback requires exactly one existing nonnegative kilogram iridium
technosphere input, the declared supplier identity, no custom exchange formula,
and one active supplier at its existing location in the current database.
The supplier must produce one kg of the same reference product. Missing,
duplicate, changed-product or incompatible-unit matches preserve the input
and record an explicit diagnostic. A wrong unit on a present configured
market raises a configuration error. Other material rules do not opt into
this fallback; no producer is selected for an absent source input.

The conversion file identifies the activity as one **1 MWe stack per unit**,
so its conversion is one MW/unit: kg/MW becomes kg per stack, without a
factor of 1,000 or a conversion to kg/kWh. Hydrogen-output, stack lifetime,
replacement and operating-energy coefficients are retained. The source hydrogen
recipe's stack demand already includes replacements; changing kg/stack does
not add another lifetime factor. Provenance records the requested market,
actual refinery, retained location, selection mode and converted target.
Direct-metal comparisons include the declared fallback provider.

The static PEM stack still purchases **0.8 kg** iridium. The new supplier uses
the Argonne-derived, economic-allocation reference, including the
commercial-dose flotation proxies and purchased-water adjustment. It remains
a partial engineering inventory: final-refinery reagent make-up, remaining
direct emissions, extraction recovery losses, complete water returns and waste
treatment are unresolved. Missing exchanges must not be interpreted as zero
burdens. Changes in impacts relative to the legacy recipe are a model
substitution, not a measured improvement in mining performance.

The supplier includes **1 kg of Iridium, in ground per kg of iridium supplied**.
This product-content resource attribution is a Premise extension to the
historical CLIC source snapshot. The
elementary-flow name is ``Iridium``, with categories
``natural resource::in ground``. Its amount is not multiplied by the
economic allocation factor used for pooled operating burdens. No
mining or refining recovery-loss factor is assumed.

Retain this supplier as a qualified partial reference. There is no quantified
bound on the effect of its unresolved coverage; economic allocation alone
does not establish completeness. Assess the supplier substitution at a fixed
iridium quantity, and assess catalyst-loading changes with the supplier held
fixed. Their combined effect on a future stack must not be attributed wholly
to cleaner production or wholly to lower metal demand. Filling coverage gaps
requires additional source data rather than treating missing flows as zero.

The supplier's source technosphere and biosphere versions are both 3.12. Its
separate import declaration preserves the remaining PGM inventory source's 3.8 source
version and the electrolysis inventory source's 3.9 source version. Premise's existing
migration machinery translates each source to the requested output version;
the foreground inventory source omits machine-specific native links. This does not
claim that older output versions reproduce identical background burdens.
The foreground compilation is CC BY 4.0; referenced background data retain
their separate terms. Source qualifications and compiler attribution are recorded on the linked
CLIC inventory page.

.. _metals-pem-reference:

PEM catalyst reference
~~~~~~~~~~~~~~~~~~~~~~~~~

Use the matched 2022 baseline in Badgett et al. (2024),
`NREL/TP-6A20-87625 <https://docs.nlr.gov/docs/fy24osti/87625.pdf>`_,
Table 1 (printed page 5), Figure 3 and section 3. The anode contains
2 mg Ir/cm² and the cathode 1 mg Pt/cm² at 2 A/cm² and 1.9 V/cell:

.. math::

   A_{sum} = \frac{10^6\ W}{2\ A/cm^2 \times 1.9\ V}
             = 263157.895\ cm^2

   m_{Ir} = A_{sum} \times 2\ mg/cm^2 \times 10^{-6}\ kg/mg
             = 0.526315789\ kg/MW

   m_{Pt,catalyst} = A_{sum} \times 1\ mg/cm^2 \times 10^{-6}\ kg/mg
             = 0.263157895\ kg/MW

This pure-Ir anode has zero Ru. That zero is specific to the chosen design;
it does not describe every PEM catalyst. Loadings refer to contained metal,
not oxide mass. The summed area already includes every cell: multiplying by
300 cells again would double-count the stack. The report's rounded
300 × 877 cm² geometry gives 999,780 W, 0.022% below 1 MW. Normalize to
exactly 1 MW of nominal stack DC terminal power; AC-system power and delivered
hydrogen energy have different boundaries. Treating the existing ``1MWe``
activity as this DC stack reference is an explicit capacity-basis proxy.

For the default **prospective** case, hold the 2022 baseline over 2020–2022
(the 2020 value is a backcast proxy). From 2022 to 2050, reduce both loadings
linearly to the report's paired very-low-PGM case in Table A-7 (printed
page 65): 0.4 mg Ir/cm² and 0.1 mg Pt/cm². This gives **0.105263158 kg Ir/MW**
and **0.026315789 kg cathode-catalyst Pt/MW** in 2050, reductions of 80% and
90% respectively for electrode catalysts. Add hardware coating Pt separately
as described below; 0.026315789 kg/MW is not the total Pt requirement.
Ru remains zero throughout. Intermediate years follow the same common
calendar fraction; their Ir/Pt ratio evolves with the paired loadings rather
than combining independent sample medians.

The report does **not** assign a calendar date to this case. Reaching it in
2050 and interpolating linearly are explicit scenario assumptions, not a
published forecast or achieved observations. Section 3.5 and Figure 25 treat
these as theoretical isolated changes. Use only the loading-reduction case;
do not also credit the report's separate 5 A/cm² current-density case.
Retain 2 A/cm² and 1.9 V/cell (3.8 W/cm²), the same nominal DC capacity,
hydrogen productivity and replacement schedule. Thus only catalyst loading
changes: there is no additional reduction from higher power density,
efficiency or longer life. The common 2022 knot prevents improvement being
credited before the reference's status year.

Lower loading at unchanged performance and durability is an assumption.
The report explicitly warns of degradation and efficiency trade-offs,
especially under dynamic operation; this is not a demonstrated commercial
trajectory. The unchanged lifetime allocation remains a separate proxy,
as described below. Evaluate the constant-loading sensitivity alongside the
prospective case when assessing how this assumption affects metal demand.

Equal CSV mean/median/min/max values specify a deterministic scenario, not
zero engineering uncertainty. Outside the 2020–2050 support, preserve source
inputs. The ``design_group`` on the three catalyst rules requires complete
configured membership, supported finite intensities, and valid kilogram
suppliers for both positive inputs before changing any member. A missing or
incompatible supplier cannot leave a partially changed catalyst set. No Ru
market is required to apply its explicit zero. Provenance identifies the
matched group, requested year, selected intensities and temporal support.

The **fixed-baseline** sensitivity retains 0.526315789 kg Ir/MW and
0.263157895 kg cathode-catalyst Pt/MW over the same years. With the default
hardware coatings, its total Pt is 0.545034298 kg/MW throughout. This
comparison isolates catalyst-loading assumptions while keeping the same
non-catalyst inputs. It is an alternative assumption, not an additional
reduction applied to the prospective case.

Platinum hardware coatings
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The stack's direct platinum input combines cathode catalyst, anode porous
transport-layer coating and bipolar-plate coating. Each contribution is
counted once using the geometry below.

The coating reference assumes a **100 nm Pt film on both
nominal flat faces of each anode PTL and bipolar plate**. The report directly
specifies 100 nm only for the PTL (printed page 30). Applying that thickness
to bipolar plates and choosing both faces are explicit engineering
assumptions. Figure 3 gives an 877 cm² active cell area, PTL area plus a 10%
processing buffer, and 35 × 35 cm (1225 cm²) plate footprint. Use these as
nominal coated footprints: 1.1 times active area for the PTL, and the full
plate plane for bipolar plates, without subtracting ports or masked seals.
Do not apply another 10% manufacturing-loss multiplier. The earlier
`Mayyas report <https://docs.nlr.gov/docs/fy19osti/72740.pdf>`_ used a gold
coating; its gold is not silently interpreted as additional platinum.

Using `NIST's Pt density <https://physics.nist.gov/cgi-bin/Star/compos.pl?matno=078>`_
of 21.45 g/cm³ (21,450 kg/m³):

.. math::

   N_{equiv} = \frac{263157.895\ cm^2}{877\ cm^2/cell}

   m_{Pt,PTL} = \frac{263157.895}{10^4}\ m^2
                 \times 1.1 \times 2 \times 100\times10^{-9}\ m
                 \times 21450\ kg/m^3
                 = 0.124184211\ kg/MW

   m_{Pt,BPP} = N_{equiv} \times \frac{1225}{10^4}\ m^2
                 \times 2 \times 100\times10^{-9}\ m
                 \times 21450\ kg/m^3
                 = 0.157692192\ kg/MW

Exact 1 MW normalization uses about 300.066 cell equivalents; the source's
rounded 300-cell assembly is 999,780 W. Two bipolar-plate face equivalents
per cell represent the internal shared faces and terminal-facing surfaces;
do not add two further whole, two-sided end plates. These are projected
flat-film areas, not measured microscopic fibre or pore surface areas.

The resulting coating reference is **0.281876403 kg Pt/MW**. With unchanged
coating geometry at all years, total Pt declines from **0.545034298 kg/MW**
in 2020–2022 to **0.308192192 kg/MW** in 2050. Electrode catalyst retains
its 90% reduction; the total declines by about 43.5% because the coating
has no separately established future-thrifting trajectory. Coatings use
the existing replacement-inclusive stack allocation: four stacks imply
four coating sets, not another lifetime or replacement multiplier.

Coating sensitivities can isolate the coated area and film thickness:
using one face halves the nominal coated-face count, while a 20 nm film
on both components uses one fifth of reference coating mass. A
`manufacturer reports 20–100 nm for PTLs <https://mds.umicore.com/en/electroplating/news-media/news/ultra-thin-uniform-platinum-coating-for-ptls-in-pem-electrolysers/>`_,
but that does not validate a 20 nm bipolar plate or this complete system.
Coating only active-area planes omits the PTL buffer and outer plate
footprint. A catalyst-only comparison omits the hardware coating and does
not establish zero physical coating. These alternatives can be considered
with either catalyst-loading assumption.
These are engineering sensitivities, not statistical bounds or demonstrated
commercial designs. The default retains the 100 nm, two-face reference.

Retained catalyst and nominal flat-film coating masses assume 100%
incorporation at the direct metal-purchase boundary. Real pore/fibre area,
coating penetration, flow-channel surface, masks, discontinuity, deposition
utilization, manufacturing rejects/recovery, process energy and treatment
remain unresolved. No factory-line cost yield is interpreted as a measured
metal recovery yield. The overall inventory remains a reference model with
these gaps; the coating addition does not validate the entire stack.

The hydrogen recipe uses 54 kWh/kg H₂, 20 years, 8,000 hours/year, 18.52 kg H₂/h,
and three replacements (four stacks total); its specifications list 45,000
hours nominal stack life. Thus demand is four stacks per 2,963,200 kg H₂,
not another lifetime multiplier on catalyst mass. NREL separately reports
51.1 stack + 4.2 balance-of-plant kWh/kg H₂. This targeted change does not claim
that the full hydrogen system matches NREL's performance, hardware or lifetime.
No primary/secondary share or supply mix is changed. Rebuild scenarios to
apply it; source inventories, saved databases, indicators and dashboards are
not rewritten.

.. _metals-soec-reference:

Matched SOEC ceramic reference
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The SOEC reference represents electrolyte and blocking-layer materials with
explicit oxide supplies. Gerloff (2021),
`section 2.2.3 <https://doi.org/10.1016/j.est.2021.102759>`_, used mixed
rare-earth concentrate as an environmental-impact proxy for unavailable
yttrium data. That concentrate is not a measured physical ingredient and is
not purchased alongside the explicit oxides. Concentrate masses and purity
labels cannot be treated as assays of the pure oxides.

The reference in ``soec_ceramic_reference.json`` reconciles just the YSZ
electrolyte and YDC blocking-layer package. It uses 0.425 kg YSZ and
0.262 kg YDC per source kW, and retains Gerloff's existing 0.88 capacity
exponent from 1 kW to 1 MW. This gives 185.519229 kg YSZ and 114.367148 kg
YDC per nominal 1 MW stack. The reference compositions are:

* YSZ: 8 mol% Y₂O₃ among the binary oxides, with 92 mol% ZrO₂.
* YDC: Ce₀.₈Y₀.₂O₁.₉, with 20% Y on cation sites. Its oxide mixture
  contains 0.1 mole Y₂O₃ per 0.8 mole CeO₂.

These are explicit reference compositions, not 8% and 20% mass fractions.
Pure-oxide inputs are calculated with the documented molar masses:

.. math::

   w_{Y_2O_3,YSZ} = \frac{0.08 M_{Y_2O_3}}
      {0.08 M_{Y_2O_3} + 0.92 M_{ZrO_2}}

   w_{Y_2O_3,YDC} = \frac{0.1 M_{Y_2O_3}}
      {0.1 M_{Y_2O_3} + 0.8 M_{CeO_2}}

The resulting purchases are 41.612603 kg Y₂O₃, 160.019911 kg ZrO₂ and
98.253863 kg CeO₂ per stack, summing to 299.886377 kg ceramic. The two
proxy representations are excluded from these separately calculated oxide
contributions. Both the source
Excel inventory and runtime CSV use the same oxide basis. The three rules
share a ``design_group``: missing suppliers, incompatible units, missing
coefficients or unsupported years prevent a partial ceramic update.
Within the support, direct oxides are replaced once, not added on top.

.. list-table:: Contained-metal coefficients, kg metal per nominal MW stack
   :header-rows: 1

   * - Year
     - Y
     - Zr
     - Ce
   * - 2020
     - 32.767592
     - 118.466316
     - 79.987324
   * - 2050, prospective assumption
     - 6.016672
     - 21.752377
     - 14.686997

Gerloff's supplement Figure 5 and Häfele's (2016) supplement Figure S1/Table
S2 support the component interpretation; the latter identifies YDC and
alternative air electrodes. The 0.425/0.262 kg source component masses are
reconstructed from Gerloff's rounded entries and the attributed Häfele
observations in the supporting material-intensity compilation. Without
the capacity exponent, the reference chemistry reproduces its separately
attributed Y, Zr and Ce quantities within 0.001 kg/MW. Primary experimental
sources in the JSON support the chemical conventions; they do not validate
this manufacturer's complete stack. The main-article numerical bill of
materials remains an unresolved source limitation.

Future treatment and sensitivities
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The prospective assumption uses the 2050 central
target of 6.016672 kg Y/MW. All three oxide inputs decline linearly together
from 2020 to 2050, maintaining ceramic composition and component ratio.
This assumes an 81.64% reduction in ceramic mass per MW. It is not an
independently demonstrated future design, performance improvement or
durability guarantee. Steel, non-ceramic electrode inputs and manufacturing
energy are not automatically reduced with this package; existing hydrogen
efficiency and lifetime assumptions are retained. YSZ in any separately
omitted fuel-electrode support is not covered by this calculation.

Reference rows are deterministic (mean = median = min = max), with
explicit scenario sensitivities. A **fixed-baseline** comparison holds the
ceramic package constant through 2050. A **linear-capacity** comparison
scales the source component masses linearly to
1 MW, increasing the 2020 package by a factor of 2.290868 relative to the
default. It retains the same absolute 2050 Y target, so its stronger
subsequent reduction is also an assumption. The original sublinear capacity
exponent is retained for continuity, not established as correct physical
area scaling. Use the linear case to assess this material sensitivity.

Oxide purchases assume complete incorporation. Production losses,
deposition rejects/recovery and additional ceramic fabrication remain gaps.
Alternative air-electrode recipes, uncertain La/Sr amounts, the glass-sealant
silicone proxy, Ni/YSZ support, steel and whole-stack manufacture/lifetime
require separate review. Existing SOEC specifications allocate one initial
stack plus seven replacements over 3,776,000 kg lifetime H₂ output. Those
eight stacks already multiply each stack's oxide recipe; kg/MW must not be
multiplied by eight again. The correction does not validate all system-level
SOEC metal demand. Primary/secondary shares and saved results are unchanged.

.. _metals-resource-recipes:

Resource-attribution details
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

How resource amounts are set
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The content factors, source identities and boundary choices are declared in
``premise/data/metals/resource_attribution.json``. The existing factors retain
their global version/system-model applicability. Several inherited factors
represent recoverable content inferred from production chains; they are
attribution conventions, not independently verified concentrate assays. Their
original database-version derivations remain a separate scientific-review task.

For a pure-metal reference product, the target resource flow is nominally set
to 1 kg per kg of product where the correction applies. Other co-mined metal
resource flows are set to zero. For metal-bearing intermediates, such as
beryllium hydroxide, chromite ore concentrate, or titanium dioxide products,
an explicit content factor is used where available instead of treating 1 kg
of intermediate as 1 kg of pure metal. If no explicit factor is known for an
ore, concentrate, or mineral product, the original target resource amount is
retained while other co-mined metal resource flows are set to zero. That
retained amount is not an independently established metal content. Non-metal
resource flows, including gangue, are preserved.

Downstream material requirements and losses are retained. A refined-metal
supply chain can therefore require more than 1 kg of attributed metal resource
per kg of product. A result close to 1 kg/kg is not, by itself, proof of a
correct physical balance throughout the supply chain.

Stibnite concentrate uses its documented 70 wt% Sb2S3 content, or approximately
0.501807 kg Sb/kg concentrate. This replaces a factor fitted to the legacy
refining recipe. The explicit iron-precipitation recipe requires approximately
1 kg Sb resource/kg output; the legacy lead-smelting proxy requires about
2.012 kg/kg with its retained 4.009 kg concentrate input. The latter is an
inventory/yield limitation, not a reason to reduce the concentrate's Sb content.

The correction is data-driven and applied directly from the transformed
database. *premise* scans non-market datasets from the mining-share mapping and
additional extraction-like datasets with kilogram-scale
``natural resource::in ground`` exchanges. It then matches the in-ground
resource flow to the dataset reference product. Only these elementary resource
flows are modified: technosphere exchanges and other biosphere exchanges are
left unchanged.

The matched target flow is set to the target-metal content of the reference
product, and other co-mined in-ground resource flows are set to zero. For
mapped pure-metal suppliers that do not contain a target resource flow, the
missing in-ground metal flow is added at 1 kg per kg of reference product only
with primary-route evidence and when it is not already supplied upstream.
Markets are traversed when checking the upstream chain. A missing supplier,
cycle or depth limit is unresolved evidence, not proof that extraction is absent.
Such cases preserve the source and emit a diagnostic. Waste treatment,
recovery and recycling activities never acquire virgin extraction flows through
this correction. Activities with non-kilogram reference units are excluded.
Primary mines retain their own extraction when they consume metal-containing
reagents. For other producers, upstream presence can remove a duplicate direct
resource only when the positive target-bearing feed mass covers the target
amount. This is a conservative screening condition, not a recovery-yield model.

The material-path check uses kilogram inputs and their reference product, using
the supplier name only when a product is missing. Energy and service exchanges
with industry names such as ``electricity, cobalt industry`` are not material
feeds. Carrier suppliers must still resolve uniquely before traversal stops at
their downstream-attribution boundary.

``primary zinc production from concentrate`` has an explicit primary extraction
boundary for the ``zinc`` output fed by ``zinc concentrate``. Its small zinc and
zinc-oxide process inputs can return through the zinc market to the same primary
producers; those loops do not replace extraction from the concentrate. All
positive target-bearing suppliers must resolve uniquely, the concentrate feed
must weigh at least 1 kg per kg output, and the other target-bearing inputs must
total less than 1 kg even assuming pure metal. These are applicability checks
for the existing attribution convention, not inferred grades or yields. The
regional boundaries are planned together before checking downstream consumers,
so one producer's extraction cannot conceal missing attribution at others.
The zinc and zinc-oxide input amounts and their supply-chain burdens are retained.
Cycles without such an explicit boundary remain unresolved.

Preserved-resource diagnostics
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A preserved activity does not necessarily need a direct resource correction.
After metal-market relinking, a read-only applicability review separates
non-metal mineral inventories and downstream metal supplies from unresolved
resource boundaries. It does not change any exchange amount or provider.

Sand, gravel and other non-metal mineral cases are outside this correction
only when neither their in-ground flows nor their product identify a target
metal. For a downstream metal product with no direct in-ground resource, every
relevant material branch must reach a positive target-resource flow or an
explicit secondary-supply boundary. The latter is restricted to cut-off
inventories: source ``Recycled Content cut-off`` leaves without positive
technosphere inputs, or recycling-treatment activities explicitly supplying
scrap. Recovery is not inferred merely from a zero resource amount or a name
containing ``used``. This follows the primary/secondary boundary described in
`ecoinvent's cut-off system model <https://support.ecoinvent.org/system-models>`_;
the recycling process's own burdens remain in the supply chain. Missing or
ambiguous providers, unassigned attribution
carriers, unsupported material units, isolated cycles and depth limits retain
warnings. Connected trade loops are accepted for diagnostic coverage only when
every reachable branch leads to an established boundary.

Material labels are distinguished from their purpose or origin clauses. A
carbon anode ``for aluminium electrolysis`` is not aluminium feedstock;
magnesium or chlorine ``for reuse in titanium`` production is not titanium.
These exclusions affect the diagnostic traversal, not supplier quantities or
the existing correction algorithm. The evidence records ignored labels and
the extraction/secondary boundaries actually found.
Unit-based capital equipment is excluded from the material feed. A negative
slag exchange is recognized as outgoing waste treatment only if its unique
provider has a matching negative kilogram reference production; an unverified
negative material quantity remains unresolved. Neither exclusion removes the
equipment or waste-treatment burden from the inventory.

Verified non-applicability decisions remain in the metals mapping and
structured provenance, rather than appearing as unresolved warnings. The
``sector:metals:resource_scope`` validation phase counts every reviewed decision,
including the unresolved cases that still warn. Coverage establishes where
attribution occurs; it does not establish a weighted mass balance, concentrate
assay, recovery yield or the correctness of inherited allocation factors.
Mixed-metal products and uncertain co-mined contents retain their source flows
and explicit review warnings.

Copper-cathode, silver and lead co-products of ``primary zinc production from
concentrate`` have corresponding exact primary boundaries. A positive uniquely
resolved zinc-concentrate feed must cover at least 1 kg/kg output, while named
target-bearing reagent inputs must total less than 1 kg/kg. Those reagents and
their upstream burdens are retained; they cannot replace the missing primary
co-product extraction. Failed supplier/unit/flow checks preserve the candidate
and emit a diagnostic instead of falling back to generic attribution.
The lead case retains its small lead and lead-concentrate process inputs;
those auxiliary supplies do not account for the kilogram of lead co-product
assigned to the primary zinc-concentrate route. This extends the same nominal
pure-metal attribution convention, not a new concentrate assay or a complete
deallocation of the economically allocated technosphere inventory.

Primary lithium carbonate production from concentrated brine or spodumene has
a dataset-specific Li2CO3 content boundary (0.187852 kg Li/kg carbonate). Every
positive primary mineral-market branch must resolve to a supported primary
provider. Recycled carbonate and downstream chloride conversion, electrolysis
and foil finishing receive no additional extraction. Existing elemental Li
extraction on a non-brine mineral supplier blocks this boundary to prevent
double counting. The source secondary share, Spodumene mineral indicator and
downstream losses are retained; mineral and elemental indicators are not additive.

``sodium arsenide production from Imperial smelting furnace`` receives
0.520683 kg Arsenic/kg nominal Na3As at its documented co-product boundary,
with a uniquely resolved zinc feed and no arsenic-bearing material feed.
Subsequent arsine conversion and high-purity arsenic production retain their
losses and inherit this extraction. The zinc-based proxy's Zinc requirement
remains: this fills missing arsenic attribution, not the unresolved host-metal
proxy allocation. Alternative arsenide syntheses are excluded.

The two exact metallurgical-silicon reduction process names receive nominal
1 kg Silicon/kg output only with a uniquely resolved positive silica-sand feed
of at least 1 kg and less than 1 kg of named silicon-bearing material inputs.
Later purification inherits this extraction. Sand resource and process inputs
are retained, and generic sand receives no elemental-Silicon characterization
factor. The nominal product convention is not an independent purity assay.

For the ion-adsorption-clay carbonate branch, rare-earth resource attribution
is transferred as one coupled operation from the carbonate carriers to every
separated single-element oxide output, including regional proxies. Formula
conventions are CeO2, Pr6O11, Tb4O7 and the other named sesquioxides (M2O3).
All extracted REEs must have supported oxide outputs and existing biosphere
flows; every positive carbonate-market branch must resolve to the declared
carriers. An unknown consumer, unsupported oxide, missing provider, cycle or
duplicate target preserves the whole branch. This prevents clearing shared
extraction while repairing only a subset of its outputs.
Consumers handled by another resource boundary still count as unhandled
carbonate users unless they belong to this oxide branch.

Only transferred REE resources are cleared on these carbonate carriers. Clay,
gangue, other resources, quantities and reduction losses are retained. The
separate 50%/70% REO branches and their mixed oxides are unchanged. Dysprosium's
selected losses consequently retain about 1.19 kg Dy resource/kg metal after
this correction. Lutetium participates in the complete resource transfer but
has no indicator in the current 65-indicator RELICS mapping.

Generic carrier intermediates whose resource attribution is handled by
downstream metal-specific datasets, such as platinum group metal concentrate,
have their direct metal resource flows cleared to avoid double counting.
Explicit product-content factors are used to resolve otherwise ambiguous
metal-bearing products such as copper-cobalt ore; broader labels such as
lead-zinc concentrates remain ambiguous unless an explicit factor exists for
that product.

One reviewed exception retains the source ``Copper`` extraction on the
``cobalt production`` / ``copper, anode`` aggregate. Its native inventory
includes cradle-to-gate extraction directly and has no copper-bearing material
feed. Clearing its allocated Copper flow erased that branch's extraction,
without a replacement boundary at electrorefining. The exception retains the
supplied amount and its uncertainty, while other co-mined resources are cleared
as before. It requires one positive target flow, a one-kg reference and no
incoming copper-bearing material; unsupported contexts preserve the source and
warn. The retained amount is an allocated inventory value, not copper-anode
purity, and is not normalized to 1 kg. The native inventory cites the
`Cobalt Institute/ERM refined-cobalt inventory
<https://lca-data.cobaltinstitute.org/datasetdetail/process.xhtml?stock=default&uuid=071d5149-b91b-4f4d-b245-ad620f51e795&version=00.00.000>`_.

Diagnostic traversal through ``copper, anode`` is coupled to that reviewed
source boundary. Every branch must still resolve to extraction or a supported
secondary boundary; a carrier label alone does not establish coverage. The
nickel-rich electrolyte route is followed in its native cubic metres when
the exchange and provider reference units agree. Its existing kilogram Nickel
resource flow is per cubic metre of that provider. This locates extraction
without assuming a density or equating a cubic metre with a kilogram; all
source conversion quantities remain unchanged. Diagnostic coverage still does
not validate allocated resource quantities as a physical mass balance.

The remaining copper warning path reaches ``smelting and refining of nickel
concentrate, 16% Ni`` / ``copper concentrate, sulfide ore``. This old proxy
documents joint nickel/copper refining, but its copper-concentrate output has
no independently supported elemental-Copper attribution. Its nickel-concentrate
feed is allocated to the nickel route by the generic correction. A new copper
content or a transfer from that feed requires a source-specific review of the
co-product definition and allocation. The branch remains unresolved; no generic
concentrate grade or one-kg Copper amount is assigned to it.
Explicit scrap-recovery outputs and outgoing recyclable credits backed by
cut-off scrap suppliers are distinguished from that primary resource gap;
their supplier quantities and recycling burdens remain unchanged.

Ambiguous or duplicate targets in strict correction calls raise errors. Other
unresolved activity roles and upstream chains produce preservation diagnostics.
Intentional zero resource flows are deterministic and lose their former
uncertainty parameters. Positive corrected flows retain proportionally rescaled
distribution parameters; this propagates source uncertainty, rather than
estimating uncertainty in the attribution convention itself.

The markets are relinked to metals-consuming activities throughout the database.

Graphite
~~~~~~~~~~

**CLIC dataset pages:** `natural graphite production, coated <https://clic.psi.ch/datasets/natural-graphite-production-coated/>`__; `synthetic graphite production <https://clic.psi.ch/datasets/synthetic-graphite-production/>`__.

*premise* includes new inventories for:

* natural graphite, from `Engels <https://doi.org/10.1016/j.jclepro.2022.130474>`__ et al. 2022,
* synthetic graphite, from `Surovtseva <https://doi.org/10.1111/jiec.13234>`__ et al. 2022,

forming a new market for graphite, with the following datasets:

 ===================================== =========== ===========
  Activity                              Location
 ===================================== =========== ===========
  market for graphite, battery grade                1.0
  graphite, natural                     CN          0.8
  graphite, synthetic                   CN          0.2
 ===================================== =========== ===========

to represent a 80:20 split between natural and synthetic graphite,
according to `Surovtseva <https://doi.org/10.1111/jiec.13234>`__ et al, 2022.

These inventories can be found here: `natural graphite production, coated (CN) <https://clic.psi.ch/datasets/natural-graphite-production-coated/>`__; `synthetic graphite production (CN) <https://clic.psi.ch/datasets/synthetic-graphite-production/>`__.

Cobalt
~~~~~~~~

**CLIC dataset pages:** `cobalt sulfate production, from copper mining, economic allocation <https://clic.psi.ch/datasets/cobalt-sulfate-production-from-copper-mining-economic-allocation/>`__; `cobalt sulfate production, from copper mining, mass allocation <https://clic.psi.ch/datasets/cobalt-sulfate-production-from-copper-mining-mass-allocation/>`__; `cobalt metal production, from copper mining, via electrolysis, economic allocation <https://clic.psi.ch/datasets/cobalt-metal-production-from-copper-mining-via-electrolysis-economic-allocation/>`__; `cobalt metal production, from copper mining, via electrolysis, mass allocation <https://clic.psi.ch/datasets/cobalt-metal-production-from-copper-mining-via-electrolysis-mass-allocation/>`__.

New inventories of cobalt are added, from the work of Dai, Kelly and `Elgowainy <https://greet.es.anl.gov/publication-update_cobalt>`__, 2018.
They are available under the following datasets:

.. list-table::
   :header-rows: 1

   * - Activity
     - Location
     - CLIC dataset page
   * - cobalt sulfate production, from copper mining, economic allocation
     - CN
     - `economic allocation <https://clic.psi.ch/datasets/cobalt-sulfate-production-from-copper-mining-economic-allocation/>`__
   * - cobalt sulfate production, from copper mining, energy allocation
     - CN
     - —
   * - cobalt metal production, from copper mining, via electrolysis, economic allocation
     - CN
     - `economic allocation <https://clic.psi.ch/datasets/cobalt-metal-production-from-copper-mining-via-electrolysis-economic-allocation/>`__
   * - cobalt metal production, from copper mining, via electrolysis, energy allocation
     - CN
     - —

These cobalt inventories can be selected when
by the Cobalt Development Institute (CDI) since ecoinvent 3.7, which seem to lack transparency.

These inventories can be found here: `cobalt metal production, from copper mining, via electrolysis, economic allocation (CN) <https://clic.psi.ch/datasets/cobalt-metal-production-from-copper-mining-via-electrolysis-economic-allocation/>`__; `cobalt sulfate production, from copper mining, economic allocation (CN) <https://clic.psi.ch/datasets/cobalt-sulfate-production-from-copper-mining-economic-allocation/>`__.

Lithium
~~~~~~~~~

**CLIC dataset pages:** `market for lithium carbonate, battery grade <https://clic.psi.ch/datasets/market-for-lithium-carbonate-battery-grade/>`__; `market for lithium hydroxide, battery grade <https://clic.psi.ch/datasets/market-for-lithium-hydroxide-battery-grade/>`__.

New inventories for lithium extraction are also added,
from the work of `Schenker <https://doi.org/10.1016/j.resconrec.2022.106611>`__ et al., 2022.
They cover lithium extraction from five different locations in Chile, Argentina and China.
They are available under the following datasets for battery production:

.. list-table::
   :header-rows: 1

   * - Activity
     - Location
     - CLIC dataset page
   * - market for lithium carbonate, battery grade
     - GLO
     - `View dataset <https://clic.psi.ch/datasets/market-for-lithium-carbonate-battery-grade/>`__
   * - market for lithium hydroxide, battery grade
     - GLO
     - `View dataset <https://clic.psi.ch/datasets/market-for-lithium-hydroxide-battery-grade/>`__

These inventories can be found here: `market for lithium carbonate, battery grade (GLO) <https://clic.psi.ch/datasets/market-for-lithium-carbonate-battery-grade/>`__; `market for lithium hydroxide, battery grade (GLO) <https://clic.psi.ch/datasets/market-for-lithium-hydroxide-battery-grade/>`__.

.. raw:: html

   <span id="source-provenance-and-currency"></span>

Sources and data dates
~~~~~~~~~~~~~~~~~~~~~~~~

.. include:: /reference/generated/source-metals.inc
