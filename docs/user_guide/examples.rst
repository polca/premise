Example notebooks and integrations
====================================

Example notebooks
-------------------

Start with the current :doc:`/getting_started/preparation` walkthrough and
quickstart notebook. The `numbered notebook series <https://github.com/polca/premise/tree/76dbf845ef73bb765024dda1143960a24964a5fe/examples>`_
also covers scenario inputs, exports, and analysis workflows for *premise*.

ScenarioLink plugin
---------------------
ScenarioLink lets you download databases generated with Premise for IAM
scenarios directly from Activity Browser, without running Premise yourself.
It works only with **Activity Browser 2.x**. No version compatible with
**Activity Browser 3.x** is currently planned.
You can find it in the `ScenarioLink repository <https://github.com/polca/ScenarioLink>`_.

Example status and prerequisites
----------------------------------

The quickstart notebook and first-scenario script require licensed inputs for
a full build. Their setup and write steps are also checked with synthetic
inputs and stubbed builds. Inventory inspection, validation-findings and
sensitivity examples execute in isolated storage with illustrative data.
Download the :download:`execution record </examples/status.json>` for the dates
and outcomes of the documentation checks.

Inline Python snippets elsewhere require the setup identified on their page.
An ellipsis (``...``) denotes omitted user configuration and is not a runnable
constructor argument. These partial snippets are syntax-checked, not counted
as complete scenario executions. API examples in docstrings follow the same
convention.
