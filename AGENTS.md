# Conductor Lite

Read [the user guide](portable/README.md) and [design](portable/DESIGN.md) before changing runtime behavior. The application, examples, build script and tests live under `portable/`. Keep the runtime standard-library only.

From `portable/` run `python3 -B -m unittest discover -v` and `python3 build.py`. Use temporary job directories and simulated Slurm commands. Keep site files and credentials out of commits. Follow the [contribution policy](.github/AGENT_GIT_POLICY.md).
