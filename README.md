# ``premise``

<div style="text-align:center">
<img src="https://github.com/polca/premise/raw/master/docs/large.png" alt="premise logo" height="300"/>
</div>

# **PR**ospective **E**nviron**M**ental **I**mpact As**SE**ssment
## Coupling the ecoinvent database with projections from Integrated Assessment Models (IAM)


<p align="center">
  <a href="https://badge.fury.io/py/premise" target="_blank"><img src="https://badge.fury.io/py/premise.svg" alt="PyPI version"></a>
  <a href="https://anaconda.org/conda-forge/premise" target="_blank"><img src="https://img.shields.io/conda/vn/conda-forge/premise.svg" alt="Conda version"></a>
  <a href="https://github.com/polca/premise" target="_blank"><img src="https://github.com/polca/premise/actions/workflows/main.yml/badge.svg?branch=master" alt="Build status"></a>
  <a href="https://coveralls.io/github/polca/premise" target="_blank"><img src="https://coveralls.io/repos/github/polca/premise/badge.svg" alt="Coverage status"></a>
  <a href="https://premise.readthedocs.io/en/latest/" target="_blank"><img src="https://readthedocs.org/projects/premise/badge/?version=latest" alt="Documentation status"></a>
</p>

``premise`` is a Python tool for prospective life cycle assessment. 
It allows users to project the [ecoinvent 3](https://ecoinvent.org) database into the future, 
using scenarios from Integrated Assessment Models (IAMs). It does so by 
modifying the ecoinvent database to reflect projected energy policy trajectories, include emerging
technologies, modify market shares as well as technologies' efficiency.

In practice, ``premise`` updates selected sectors and markets (e.g., electricity, heat, fuels,
transport, and industrial processes) while leaving other parts of the database unchanged unless
explicitly mapped.
Results are scenario- and model-specific, and depend on the IAM model, scenario, year, and the
ecoinvent version used.

Among others, it can be used to assess the environmental impacts of future energy systems,
and to compare different energy policies. It includes a set of IAM scenarios
and a set of tools to create custom scenarios.

The tool was designed to be user-friendly and to allow for reproducible results. 
While it is built on the [brightway framework](https://docs.brightway.dev/en/latest/), 
its outputs can naturally be used in [Activity Browser](https://github.com/LCA-ActivityBrowser/activity-browser), 
but also in other LCA software, such as [SimaPro](https://simapro.com/), [OpenLCA](https://www.openlca.org/), or directly in Python.

The tool is described in the following scientific publication: [Sacchi et al, 2022](https://doi.org/10.1016/j.rser.2022.112311).
If this tool helps you in your research, please consider citing this publication.

Also, use the following references to cite the scenarios used with the tool:

- REMIND and REMIND-EU scenarios: Baumstark et al. REMIND2.1: transformation and innovation dynamics of the energy-economic system within climate and sustainability limits, Geoscientific Model Development, 2021.
- IMAGE scenarios: Stehfest, Elke, et al. Integrated assessment of global environmental change with IMAGE 3.0: Model description and policy applications. Netherlands Environmental Assessment Agency (PBL), 2014.
- TIAM-UCL scenarios: Pye, S., et al. The TIAM-UCL Model (Version 4.1.1) Documentation, 2020.
- MESSAGEix-GLOBIOM-GAINS scenarios: Daniel Huppmann, Matthew Gidden, Oliver Fricko, Peter Kolp, Clara Orthofer, Michael Pimmer, Nikolay Kushin, Adriano Vinca, Alessio Mastrucci, Keywan Riahi, Volker Krey, The MESSAGEix Integrated Assessment Model and the ix modeling platform (ixmp): An open framework for integrated and cross-cutting analysis of energy, climate, the environment, and sustainable development, Environmental Modelling & Software, 2019, https://doi.org/10.1016/j.envsoft.2018.11.012.
- GCAM scenarios: Calvin, K., et al. GCAM v5.1: representing the linkages between energy, water, land, climate, and economic systems, Geosci. Model Dev., 12, 677–698, https://doi.org/10.5194/gmd-12-677-2019, 2019.
- OPEN-PROM scenarios: [OPEN-PROM model documentation](https://e3modelling.github.io/OPEN-PROM/).

Models
------

The tool currently supports the following IAMs:

| Model             | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
|-------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| REMIND v.3.5.2    | REMIND (Regionalized Model of Investment and Development) is an integrated assessment model that combines macroeconomic growth, energy system, and climate policy analysis. It is designed to analyze long-term energy transition pathways, accounting for technological, economic, and environmental factors. REMIND simulates how regions invest in different technologies and energy resources to balance economic growth and climate targets, while considering factors like energy efficiency, emissions, and resource availability. The model is particularly strong in its detailed representation of energy markets and macroeconomic interactions across regions, making it valuable for global climate policy assessments.                                                          |
| REMIND-EU v.3.5.2 | REMIND-EU is a regionalized version of the REMIND model that further subdivides the European region into 8 geographies (France, Germany, Portugal-Spain, etc.). It allows for more detailed analysis of energy transition pathways and climate policies within Europe, considering regional differences in energy resources, technologies, and socio-economic conditions. This model is particularly useful for assessing the impacts of European Union policies on energy systems and climate change mitigation.                                                                                                                                                                                                                                                                             |
| IMAGE v3.4        | IMAGE (Integrated Model to Assess the Global Environment) is a comprehensive IAM developed to explore the interactions between human development, energy consumption, and environmental systems over the long term. It focuses on assessing how land use, food systems, energy systems, and climate change interact under different policy scenarios. The model integrates biophysical processes, such as land-use change and greenhouse gas emissions, with socio-economic drivers like population growth and economic development. IMAGE is commonly used for analyzing sustainable development strategies, climate impacts, biodiversity loss, and exploring mitigation and adaptation options.                                                                                            |
| TIAM-UCL v.4.1    | TIAM-UCL (TIMES Integrated Assessment Model by University College London) is a global energy system model based on the TIMES (The Integrated MARKAL-EFOM System) framework, developed to evaluate long-term decarbonization pathways for global energy systems. It provides detailed insights into energy technology options, resource availability, and emission reduction strategies under various climate policy scenarios. The model focuses on the trade-offs and synergies between energy security, economic costs, and environmental outcomes. TIAM-UCL is frequently used to analyze scenarios consistent with the Paris Agreement and examine technological innovation's role in mitigating climate change globally.                                                                 |
| MESSAGEix-GLOBIOM-GAINS 2.1-M-R12 | MESSAGEix-GLOBIOM-GAINS (MESSAGE) is an integrated assessment model that couples the MESSAGEix energy system with the GLOBIOM land-use model and GAINS air-pollution module. It is used to explore long-term energy and land-use transitions and their climate and air-quality implications under different policy scenarios. |
| GCAM v.8.2        | GCAM (Global Change Analysis Model) is an integrated assessment model that simulates the interactions between energy, water, land use, climate, and economic systems on a global scale. It is designed to analyze how different policy scenarios, technological developments, and socio-economic factors influence greenhouse gas emissions, energy production and consumption, land use changes, and climate outcomes. GCAM incorporates detailed representations of energy technologies, agricultural systems, and land-use dynamics, allowing for comprehensive assessments of mitigation strategies and their implications for sustainable development. The model is widely used for exploring pathways to achieve climate targets while considering trade-offs across multiple sectors.  |

OPEN-PROM v2.2 variable and region mappings are included, but the model is not yet available for scenario generation. GAINS integration and scenario region filtering are pending.

Changelog
---------
Release notes are maintained in [`CHANGELOG.md`](CHANGELOG.md).

What's new in 2.7.2
------------------

- Export openLCA JSON-LD using Brightpath's bundled method references,
  including ecoinvent 3.11. Import the matching LCIA methods ZIP before the
  scenario ZIP.
- Preserve valid exchange formulas and their process parameters in openLCA.
- Hold the last declared mining and refining market shares in later scenario
  years.

See the [2.7.2 changelog](CHANGELOG.md#272---2026-12-02) for details.

What's new in 2.7.0
-------------------

**Version 2.7.0 makes [CLIC](https://clic.psi.ch/) the standard supplemental inventory pipeline and
adds optional commercial-license screening with documented alternatives.**

- Select versioned [CLIC](https://clic.psi.ch/) inventories lazily from the sectors and technologies
  needed by a build, retaining required workbook-only inventories automatically.
  The `inventory_source` constructor selector has been removed.
- Enable `clic_options={"license_policy": "commercial"}` to screen selected
  [CLIC](https://clic.psi.ch/) inventories and suppliers, use reviewed alternatives and stop on
  unresolved restrictions. Review the documented proxy and usage-rights scope.
- Preserve archive/version pins, migration provenance and actual replacement
  choices in reports and replayable inventory recipes. Browse all 67 reviewed
  activity and background-supplier mappings in the documentation.
- Improve source-cache preservation, inventory classification, IAM aliases,
  carbon/resource validation, compact-store amounts and export linking. Remove
  redundant runtime work while retaining validation checks.

**Regenerate scenario databases and exports to apply these changes.** Updating
Premise does not modify saved databases. Reviewed inventories retain the source
qualifications and unresolved coverage documented in the methodology.

**Modern Brightway supports Python 3.12–3.15.** Legacy Brightway requires
Python 3.12 and NumPy 1.x. Brightpath exports JSON-LD ZIPs for openLCA and CSV
files for SimaPro. Import the matching ecoinvent LCIA methods ZIP into openLCA
before importing the scenario ZIP. The read-only inventory
store API introduced in 2.5 remains the supported integration interface.

See the [2.7 release and migration guide](https://premise.readthedocs.io/en/latest/development/releases-2-7.html)
and the [full 2.7.0 changelog](CHANGELOG.md#270---2026-11-17) for details.


Documentation
-------------
[https://premise.readthedocs.io/en/latest/](https://premise.readthedocs.io/en/latest/)

Objective
---------

The objective is to produce life cycle inventories under future energy policies, 
by modifying the inventory database ecoinvent 3 to reflect projected energy policy trajectories.

Requirements
------------
* **Python 3.12 or newer** with modern Brightway; Python 3.12 for legacy Brightway.
* A licensed [ecoinvent][1] background database from version **3.8 through 3.12**.
* Scenarios available through Premise can be consulted [here](https://premisedash-6f5a0259c487.herokuapp.com/).
* If you want to use the results in the Brightway 2 framework, you need `bw2data <4.0.0`. To produce Brightway 2.5-compatible databases, you need `bw2data >=4.0.0`. See the installation instructions below for more details.

> [!NOTE]
> Please note that the ecoinvent database is not included in this package. Also, read ecoinvent's [GDPR & EULA](https://ecoinvent.org/gdpr-eula/).

> [!WARNING]
> If you wish to use standard IAM scenarios, you need to request (by [email](mailto:romain.sacchi@psi.ch)) an encryption key from the developers.

Reproducibility note
--------------------

Outputs are reproducible when using the same ``premise`` version, IAM scenario files, and ecoinvent
release. Changing any of these inputs will change the resulting database.

How to install this package?
----------------------------

Two options:

From Pypi:

    pip install premise

will install the package and the required dependencies.

``premise`` comes with the latest version of ``brightway``, which is Brightway 2.5.
This means that ``premise`` will output databases that are compatible with Brightway 2.5.


> [!WARNING]
> If you want to use the results in the Brightway 2 framework, 
> you need to specify it in the installation command:

>    pip install "premise[bw2]"


Development Conda packages support modern Brightway on Python 3.12–3.14.
Use flexible channel priority in a separate environment:

    conda create -n premise python=3.14
    conda activate premise
    conda config --env --set channel_priority flexible
    conda install -c conda-forge -c cmutel -c romainsacchi premise-bw25

Use pip for Python 3.15 or legacy Brightway on Python 3.12. The legacy
`premise-bw2` Conda variant is no longer generated because its calculator has
no Python 3.12 Conda build.


How to use it?
--------------

The best way is to follow the [numbered example notebooks](https://github.com/polca/premise/tree/master/examples).

External inventories for commercial use
--------------------------------------

To use external inventories with licenses compatible with commercial use of
Premise, we recommend the following workflow.

Premise's own license permits commercial use, but some external inventories
are published under licenses that restrict it. This workflow checks the selected
[CLIC](https://clic.psi.ch/) inventories and replaces restricted datasets with documented alternatives
where available.

First select your existing Brightway project containing the source and biosphere
databases. Adapt the database names below to that project, and set
`IAM_FILES_KEY` to your IAM encryption key in the environment.

```python
import os
from premise import NewDatabase

build_arguments = {
    "scenarios": [{"model": "remind", "pathway": "SSP2-NPi", "year": 2050}],
    "source_db": "ecoinvent-3.12-cutoff",
    "source_version": "3.12",
    "system_model": "cutoff",
    "biosphere_name": "ecoinvent-3.12-biosphere",
    "key": os.environ["IAM_FILES_KEY"].encode(),
}
sectors = ["electricity", "fuels", "battery", "cars"]

database = NewDatabase(
    **build_arguments,
    clic_options={"license_policy": "commercial"},
)
database.update(sectors)
database.generate_scenario_report(
    filepath="export/commercial", name="scenario_report.xlsx"
)
database.write_inventory_recipe("export/commercial/inventory-recipe.json")
```

Review the report's `CLIC Licenses` and `CLIC Replacements` sheets and the
adjacent license/substitution CSV files. Restricted requirements are replaced
using reviewed alternatives, unused dependencies are pruned, and essential
unresolved requirements stop the build. Some alternatives are approximate and
can materially change impacts. Ecoinvent, retained workbooks and user inventories
require separate usage rights.

To reproduce the same selection, reuse the source database, scenario settings
and sectors with the exported recipe. It restores commercial policy automatically:

```python
replay = NewDatabase(
    **build_arguments,
    inventory_recipe="export/commercial/inventory-recipe.json",
)
replay.update(sectors)
```

See the [behavior, scope and report guide](docs/reference/clic-commercial.rst)
and the [complete replacement mappings](docs/reference/clic-commercial-mappings.rst)
for candidate suppliers, conversions, sources, confidence and limitations.

Sequential scenario arrays in Brightway 2.5
--------------------------------------------

Available from ``premise`` 2.4.9.2, one export call with modern Brightway
(`bw2data >= 4`) can write a union database plus a compressed, deterministic
scenario-array ZIP. Install ``premise[bw25]`` to include the required
``bw_processing >= 1.0`` dependency.

```python
array_path = ndb.write_scenario_array_db_to_brightway(
    name="scenario-ensemble",
)
```

The initial array state is `original`; successive `next(lca)` calls select each
generated scenario in `ndb.scenarios` order and then wrap to `original`.
Append `array_path` after the database datapackages passed to `bc.LCA` so that
the joint technosphere and biosphere arrays override the base database. The ZIP
is project-specific and provides deterministic scenario enumeration, not
probability-weighted Monte Carlo sampling.

See the [complete three-IMAGE-scenario notebook example](https://github.com/polca/premise/blob/master/examples/07_sequential_scenario_arrays.ipynb)
and the [Brightway loading guide](https://premise.readthedocs.io/en/latest/load.html#sequential-scenario-arrays-modern-brightway)
for database creation, exact activity matching, multi-activity LCIA, and
wraparound/base-database checks.

## Disclaimer on the Use of IAM-Based Scenarios in Premise

It is essential to recognize the nature and 
limitations of the underlying IAM scenarios to responsibly interpret 
and apply ``premise`` outputs.

This disclaimer is informed by the critical insights and recommendations 
presented in the article:

> *de Bortoli, A., Chanel, A., Chabas, C., Greffe, T., & Louineau, E. (2025). More rationality and inclusivity are imperative in reference transition scenarios based on IAMs and shared socioeconomic pathways—recommendations for prospective LCA. Renewable and Sustainable Energy Reviews, 222, 115924. https://doi.org/10.1016/j.rser.2025.115924*

### Nature of IAM-Based Scenarios

IAMs, such as REMIND, IMAGE, MESSAGE, TIAM-UCL, and GCAM, simulate socio-technical 
transitions by combining models of the economy, energy systems, land use, 
and climate. They are used to create scenarios aligned with the Shared 
Socioeconomic Pathways (SSPs) and climate trajectories, such as the Representative 
Concentration Pathways (RCPs) framework developed by the IPCC. These models and 
pathways serve as standardized tools to explore climate mitigation strategies under 
various socioeconomic futures.

While IAMs offer a structured and policy-relevant way to explore 
decarbonization pathways, their scenarios are not predictions. 
They are "what-if" simulations based on a set of assumptions and modeling 
choices that are inherently subjective, value-laden, and reflective of 
specific worldviews.

### Key Limitations

1. **Optimistic Technological Assumptions**  
   Many mainstream IAMs assume aggressive deployment of technologies (e.g., 
   carbon dioxide removal or advanced renewables) that may not be feasible 
   due to technical, economic, or social constraints.

2. **Neglect of Demand-Side and Social Dynamics**  
   IAMs often emphasize technological solutions and underrepresent lifestyle 
   changes, equity, institutional barriers, and behavioral feedbacks.

3. **Blind Spots in Biophysical and Geopolitical Constraints**  
   Constraints on resource availability (e.g., critical minerals, land, 
   water) are often simplified or, for some IAMs, ignored.

4. **Embedded Economic Paradigm and Value Judgments**  
   The SSPs assume perpetual GDP growth and reflect neoclassical economic 
   thinking, potentially sidelining alternative visions of sustainability 
   and well-being.

5. **Underrepresentation of Justice and Global South Perspectives**  
   IAM scenarios may perpetuate global inequalities by assuming continued 
   economic and energy dominance of the Global North.

6. **Opaque Ethical Assumptions**  
   Key ethical parameters such as discount rates or equity considerations 
   are rarely made explicit, despite their large impact on outcomes.

### Recommendations for Responsible Use

- **Transparency**: Clearly state the IAM, SSP, and climate trajectory used. Communicate 
  their assumptions, scope, and limitations to end users.

- **Scenario Screening**: Where possible, favor scenarios with credible 
  assumptions regarding technology deployment, demand-side measures, 
  and material feasibility. Use extreme scenarios (e.g., RCP 1.9, RCP 6.0) 
  cautiously, as they may not reflect realistic futures.

- **Reflect Variability**: Consider using multiple scenarios or ensembles 
  to capture the uncertainty inherent in IAM projections.

- **Ethical Reflexivity**: Recognize and reflect on the value-laden choices 
  embedded in IAMs. Prioritize transparency and intergenerational equity.

### Final Note

``premise`` provides a robust, transparent foundation for scenario-based 
prospective LCA. However, the reliability and legitimacy of resulting 
assessments depend heavily on the careful selection and interpretation 
of input scenarios. Practitioners are encouraged to engage critically 
with the underlying assumptions of IAM-based projections and to use 
``premise`` in conjunction with a broader reflection on possible, 
plausible, and desirable futures.


## Support

Do not hesitate to contact [romain.sacchi@psi.ch](mailto:romain.sacchi@psi.ch).

## Current and past Contributors

* [Romain Sacchi](https://github.com/romainsacchi)
* [Alois Dirnaichner](https://github.com/Loisel)
* [Tom Mike Terlouw](https://github.com/tomterlouw)
* [Laurent Vandepaer](https://github.com/lvandepaer)
* [Chris Mutel](https://github.com/cmutel/)
* [Alvaro Hahn Menacho](https://github.com/alvarojhahn)
* [David Bantje](https://github.com/dbantje)


## Code Maintainers

* [Romain Sacchi](https://github.com/romainsacchi)
* [Alvaro Hahn Menacho](https://github.com/alvarojhahn)

## IAM Mapping Collaborators

``premise`` benefits from input from researchers in the IAM teams below who have
helped align model outputs and mappings.

### REMIND and REMIND-EU

- [David Bantje](mailto:david.bantje@pik-potsdam.de), Doctoral Researcher,
  Energy Transition Lab, Research Department Transformation Pathways, Potsdam
  Institute for Climate Impact Research (PIK)
- [Alois Dirnaichner](mailto:aloisdir@pik-potsdam.de), former researcher at
  PIK (PIK alum, 2018-2022; current
  institution: freelancer; expertise: transport and life-cycle impact
  assessment)
- [Gunnar Luderer](mailto:gunnar.luderer@pik-potsdam.de), Deputy Head,
  Research Department Transformation Pathways, and Head of the Energy
  Transition Lab, PIK

### IMAGE

- [Vassilis Daioglou](mailto:vassilis.daioglou@pbl.nl), Department of Global
  Sustainability, PBL Netherlands Environmental Assessment Agency; IMAGE team
  coordination on energy

### MESSAGE

- [Florian Maczek](mailto:maczek@iiasa.ac.at), Integrated Assessment and
  Climate Change Research Group, Energy, Climate, and Environment Program,
  International Institute for Applied Systems Analysis (IIASA)
- [Volker Krey](mailto:krey@iiasa.ac.at), Research Group Leader and Principal
  Research Scholar, Integrated Assessment and Climate Change Research Group,
  Energy, Climate, and Environment Program, IIASA

### TIAM-UCL

- Joris Šimaitis, contributor to recent TIAM-UCL and ``premise`` integration
  work; current public affiliation in 2025 publications: University of Bath.
- [Isabela Butnar](mailto:i.butnar@ucl.ac.uk), Principal Research Fellow, UCL
  Institute for Sustainable Resources, The Bartlett School of Environment,
  Energy and Resources

### GCAM

- [Tapajyoti Ghosh](mailto:tapajyoti.ghosh@wsu.edu), Assistant Professor,
  Gene and Linda Voiland School of Chemical Engineering and Bioengineering,
  Washington State University Tri-Cities
- [Brian Gentry](mailto:Brian.Gentry@nlr.gov), Researcher III — Environmental
  Engineering, Strategic Energy Analysis Center (SEAC), National Laboratory of
  the Rockies (NLR)
- [Soomin Chun](mailto:Soomin.Chun@nlr.gov), Researcher III — Decision Support
  Analysis, SEAC, NLR
- [Patrick Lamers](mailto:Patrick.Lamers@nlr.gov), Group Manager II, SEAC, NLR

## Contributing

See [contributing](https://github.com/polca/premise/blob/master/CONTRIBUTING.md).

## References

[1]:https://www.ecoinvent.org/
[2]:https://brightway.dev/

## License

[BSD-3-Clause](https://github.com/polca/premise/blob/master/LICENSE).
Copyright 2026 Potsdam Institute for Climate Impact Research, Paul Scherrer Institut.
