# compute

Generic batch runner.

- `launcher.py` runs numbered tasks (`t001`, `t002`, ...).
- Task definitions, inputs and the worker code are kept in a private repository.
- Results and full logs are packed and encrypted before they are uploaded.
- Heavy jobs are started manually only (`workflow_dispatch`); pull requests run the
  secret-free `pr-gate` only.

No credentials, data or results are stored in this repository.
Artifacts are kept for one day.
