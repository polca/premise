Choosing models, scenarios and years
======================================

Choose a model and pathway appropriate to the question, then select the
year to represent. A scenario is a conditional projection, not a forecast.

Use the `Premise IAM Scenario Explorer <https://premisedash-6f5a0259c487.herokuapp.com/scenarios/>`_
to browse the scenarios distributed with different Premise releases and
compare their data by model, scenario, sector, region and year. This can help
you choose a pathway and inspect the projections relevant to your study.

1. Check :doc:`/reference/models` for model scope and :doc:`/reference/coverage`
   for the distinction between model capability, mapped variables and file coverage.
2. Consult :doc:`/reference/scenarios` for pathway descriptions and ensure
   the corresponding scenario file is available.
3. Set the ``model``, ``pathway`` and ``year`` in the scenario dictionary.
4. Record the *premise* version, ecoinvent version/system model, IAM file and
   any custom inputs so the calculation can be reproduced.

Use :doc:`/getting_started/first-scenario` for a complete example. Differences
between models can reflect sector coverage, resolution and assumptions;
matching a scenario label does not guarantee equivalent modelling boundaries.

Local OPEN-PROM scenarios
-------------------------

Use model identifier ``open-prom`` with a local postprom export prepared
using the OPEN-PROM adapter of `iam-prep-for-premise
<https://github.com/romainsacchi/iam-preprocessor>`_. The adapter normalizes annual
energy flows to EJ/yr, retains reported carbon removal and removes the
overlapping ``EU`` aggregate while preserving its member countries and
``World``. Name the prepared scenario file ``open-prom_<pathway>.csv`` and
set the scenario's ``filepath`` to the containing directory.

OPEN-PROM reports aggregate biofuel use, not the crop or waste feedstock
breakdown. Premise uses representative crop assignments in the same YAML
mappings as other IAMs. The climate classes use the REMIND and REMIND-EU
region definitions and the European temperate convention for individual
European countries. Crop choices use the corresponding inventory proxies,
such as rapeseed for temperate oil crops and soybean for the Latin American
oil-crop route. For producer-level context, see the
`OECD–FAO Agricultural Outlook biofuel chapter
<https://www.oecd.org/en/publications/oecd-fao-agricultural-outlook-2026-2035_47874669-en/full-report/biofuels_2bb781ae.html>`_.
These assumptions select a representative crop within an existing route.
They do not estimate crop shares, waste shares, or sourcing of imports.
The export does not provide crop-specific land-use or land-use-change
factors, so these remain at background inventory values. Forest-residue
and used-cooking-oil routes continue to be regionalized separately.

For freight rail and buses, Premise uses technology-specific annual tonne-km
and passenger-km from the adapter to weight the fleet. Final energy by fuel
is used separately for efficiency trends. Fossil and biofuel blends are
counted together for the relevant powertrain. Without positive activity and
energy in both 2020 and the target year, the underlying efficiency is kept.
No fleet mix is inferred from fuel use when service is unreported.

The OPEN-PROM passenger-car market uses the reported in-use stock of each
powertrain. Equal annual distance per car makes vehicle shares equal to
vehicle-kilometre shares. Premise uses medium cars to represent each
powertrain because OPEN-PROM does not provide a size split. The World
market weights regions by their car stocks, which also assumes equal
annual distance per vehicle across regions. These are average fleet
weights, not marginal mixes. No annual distance or production volume is
inferred, and registrations and carrier energy totals do not determine the
shares or individual powertrain efficiencies.

For passenger rail, Premise reads absolute passenger-km for electric and
diesel trains as ``passenger_rail_service`` and the corresponding traction
energy as ``passenger_rail_energy_use`` on the IAM data. Diesel traction
includes both fossil diesel and biodiesel. These data do not update
passenger-train inventories or create a passenger rail market. The existing
diesel freight inventory has a different service unit and is not used as a
substitute for a diesel passenger train.

OPEN-PROM also supplies one all-size truck market per region using reported
tonne-km by powertrain. Existing inventory providers represent the mix within
each powertrain, weighted by their source production volumes when available.
OPEN-PROM does not supply a truck size split or separate conventional and
hybrid diesel energy. Premise does not create size-specific truck markets
or use these fuel totals to scale individual truck efficiencies. Only generic
all-truck markets are relinked. Size-, fuel- and emission-standard-specific
links retain their original markets.

Battery technology assumptions
-------------------------------

Battery mixes are separate from the IAM pathway. The
:ref:`mobile scenarios <mobile-battery-mix-scenarios>` compare LFP-led,
nickel-based, post-lithium-ion and mixed adoption; the
:ref:`stationary scenarios <stationary-battery-mix-scenarios>` compare
continuity and technology change. ``ndb.update("battery")`` updates all
available mixes. The capacity-market link in the consuming inventory selects
which one is used; there is no constructor-wide battery-scenario selector.
Record that market alongside the IAM pathway when reporting your assumptions.

For custom projections, see :doc:`external-scenarios` and
:doc:`/development/iam-mapping`.
