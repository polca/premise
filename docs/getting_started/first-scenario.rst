Build, validate and write your first scenario
=============================================

This example builds REMIND SSP2-NPi for 2025 with ecoinvent 3.12 cut-off.
It applies all default updates and writes a separate Brightway database.

Run the build
-------------

Complete :doc:`preparation`, then continue with the remaining cells of the
quickstart notebook. The build prompts for your IAM key, applies the scenario,
checks the result and writes it to the selected Brightway project.
Expect a full build to require substantial memory and several minutes or more,
depending on your computer and cached data.

.. _first-scenario-python-script:

Prefer a Python script?
-----------------------

In the activated environment, run the following in Python to find your names
(replace the project name with one that was printed):

.. code-block:: python

   import bw2data as bd

   print([project.name for project in bd.projects])
   bd.projects.set_current("your existing project name")
   print(list(bd.databases))

Download :download:`first_scenario.py </examples/first_scenario.py>` and edit
the four names at the top. Then run ``python first_scenario.py`` in the
activated environment. The script checks the names before prompting for the
key. Paste just the key itself, without ``key=`` or quotes. Choose a fresh
output name each time you want to write another database.
If you previously set the ``PREMISE_BW_PROJECT``, ``PREMISE_SOURCE_DB``,
``PREMISE_BIOSPHERE`` or ``PREMISE_OUTPUT_DB`` environment variables for this
script, those values still take precedence over the names in the file.

.. literalinclude:: /examples/first_scenario.py
   :language: python

Find the database
-----------------

The result is registered inside the **existing Brightway project**, not in a
new project or a standalone file in the notebook or script folder. The example
prints the database name and the project directory. To find it again later,
select the same Brightway project and run ``list(bd.databases)``.
``bd.projects.dir`` shows where Brightway stores the current project on disk.
To produce a standalone file instead, choose one of the
:doc:`/user_guide/export/index` formats.

Understanding the result
--------------------------

The output is an ecoinvent database whose mapped sectors have been updated
for the selected scenario. Unmapped activities remain part of its background.
A successful validation report checks inventory rules; it is not an
independent validation of the IAM or every scientific assumption.

Use :doc:`/user_guide/inventories` to inspect activities without copying
the entire database into Python dictionaries, :doc:`/user_guide/reports` to review changes, and
:doc:`/user_guide/export/index` for other output formats.
