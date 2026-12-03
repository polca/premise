UVEK scenario verification after the Premise fixes
==================================================

The verification series used BrightPath ``42331fa`` and concluded on Premise
``ff688d51`` on December 3, 2026. Each UVEK build ran the normal 17 sector
updates and wrote a separate Brightway verification database. The checks
compared activity and supplier identities, units, signed amounts and exchange
multiplicities with the prepared export. The relative tolerance was
``1e-10`` and the absolute tolerance was ``1e-12``.

.. list-table::
   :header-rows: 1

   * - Pathway
     - Year
     - Matching activities
     - Matching exchanges
   * - REMIND SSP2-NPi
     - 2030
     - 18,031
     - 549,308
   * - REMIND SSP2-NPi
     - 2050
     - 18,032
     - 549,424
   * - REMIND-EU SSP2-PkBudg1000
     - 2030
     - 21,649
     - 637,954
   * - REMIND-EU SSP2-PkBudg1000
     - 2050
     - 21,651
     - 638,048
   * - IMAGE SSP2-M
     - 2030
     - 20,016
     - 616,385
   * - IMAGE SSP2-M
     - 2050
     - 20,021
     - 617,055
   * - TIAM-UCL SSP2-RCP19
     - 2030
     - 18,239
     - 574,840
   * - TIAM-UCL SSP2-RCP19
     - 2050
     - 18,239
     - 573,146

All eight databases matched their exports and had zero reported sector rule
issues. The IMAGE databases also matched the earlier builds with deterministic
supplier selection. Their electricity mix and regional production-weight
checks passed in both years. The ecoinvent 3.12 cut-off REMIND control also
completed all 17 updates and wrote both years. Its graph comparison with the
earlier same-branch runs found only the effects of the previously applied
direct air capture and gasoline two-wheeler fixes.

The shared fixes cover signed direct air capture treatment forwarding and
gasoline two-wheeler energy scaling. The UVEK fixes cover repeatable supplier
selection, the TIAM-UCL oil-power proxy's source geography, and scaling
migrated vehicle energy purchases. The transport review verified 457 flagged
energy comparisons against the IAM efficiency changes and confirmed that 41
diesel shunting comparisons stayed constant.

To repeat the checks, run ``dev/capture_background_validation.py`` with the same
pathways, years, native background and CLIC archive (Zenodo record 24278693).
Use ``dev/compare_written_background.py`` to compare the captures with the
written copies and ``dev/check_written_background.py`` for the structural
checks. Keep the captures local.

The Nafion disposal sign and the vanadium slag material input belong to
separate CLIC source reviews. The verification establishes the behavior of
the tested builds. The geographic representativeness of screening proxies and
the physical interpretation of every helper overlap require further evidence.
