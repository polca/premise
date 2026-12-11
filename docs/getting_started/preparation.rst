Prepare and check your inputs
=============================

This walkthrough uses an existing ecoinvent 3.12 cut-off database and its
matching biosphere in modern Brightway. Installing Premise does not import
ecoinvent. If you have not imported it yet, see :doc:`/user_guide/source-databases`.
For the standard encrypted IAM scenarios, request a key from
`the Premise developers <mailto:romain.sacchi@psi.ch>`_.

Open the quickstart notebook
----------------------------

If you don't use Jupyter, follow the :ref:`standalone script instructions
<first-scenario-python-script>` instead.

1. Activate the Python environment where you installed ``premise[bw25]``.
   If you don't have JupyterLab in that environment, run
   ``python -m pip install jupyterlab`` there.
2. :download:`Download the quickstart notebook <../../examples/01_quickstart_brightway.ipynb>`.
   Run ``python -m jupyterlab`` in the same terminal and open the notebook.
   Use the Python kernel from that environment.
3. Run the setup cells from top to bottom. The first lists your Brightway
   projects. After you enter a project name, the next cell lists its databases.
   Enter the source, biosphere and output names in the notebook. There are no
   shell variables to set and no separate preflight script to run.

A **Python environment** contains installed packages. A **Brightway project**
contains databases. Your environment, project and ecoinvent database can all
have different names.

Use the names from your own installation
------------------------------------------

``PROJECT``
   The name of the existing Brightway project where you imported ecoinvent.
``SOURCE_DATABASE``
   The exact name of the imported ecoinvent 3.12 cut-off database in that project.
``BIOSPHERE_DATABASE``
   The exact name of the matching biosphere database in the same project.
``OUTPUT_DATABASE``
   A new name of your choice. It must not already exist in the project.

The setup cells check these names before building anything. If the project or
its databases do not appear, check that you are using the same Brightway
installation as when you imported ecoinvent. Copying a name from the example
does not create or import a database.

Enter the IAM key when prompted
--------------------------------

The build step prompts for the key. Paste only the key itself, without
``key=`` or quotation marks. Keep any ``=`` at the end of the key. Press
Enter after pasting. The input is hidden, so it may look blank. Do not put the
key in a notebook cell or script. If ``PREMISE_KEY`` is already set in your
Python session's environment, the example uses it and skips the prompt.

Continue to :doc:`first-scenario` to build and find your result.
