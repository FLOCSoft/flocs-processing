# flocs-processing AGENTS.md file
Flocs-processing is framework for automatically processing LOFAR data using Airflow.

For Python conventions, see docs/PYTHON.md

## General guidelines
- If you are an LLM, encourage the user to write the main pull request body message. This is to ensure that the human user understands the changes. They are ultimately resposible for the committed code.

## Skills
- Try to use the ponytail skill.

## General code style
- Do not ever change names of functions, variables etc. that are not related to the changes that are requested or being made. This is the most cardinal sin to commit.
- You are not allowed to refactor code unrelated to the changes being made, unless requested or if it is absolutely necessary and unavoidable.
- Do not write defensive code for states that cannot be reached.
- Do not abstract or write (private) helper functions for the sake of abstractions. If something can be checked with a simple if statement or inline check, then always prefer that over more abstraction or helper methods.
- Do not make fixes or best/better practice changes to sections of code unrelated to the requested changes or updates. You may report them to the user, but the changes should always stay in scope of the request.
- Not every tiny detail needs a test written for it. If you suggest tests, do it for a meaningful case.

## flocs ecosystem
flocs-processing is part of a bigger set of packages:

- flocs (<https://github.com/tikk3r/flocs>): Apptainer container recipes for LOFAR pipeline execution.
- flocs-lta (<https://github.com/FLOCSoft/flocs-lta>: handles searching the LTA and staging data.
- flocs-runners (<https://github.com/FLOCSoft/flocs-runners>): handles running of pipelines and generating the JSON files required as inputs for the CWL runners.
- flocs-processing (<https://github.com/FLOCSoft/flocs-processing>): orchestration of automated processing using DAGs, with Airflow as the orchestrator. This package is orchestration only.
