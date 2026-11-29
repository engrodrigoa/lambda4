# Self-hosted GitHub Actions runner on lambdaserver (ADR 0009)

The `gate` job of `.github/workflows/lc214-gate.yml` runs here: it needs the real Postgres + pgvector, the HF model
cache on the datalake disk and Ollama. It is **off** until the repository variable `LC214_SELF_HOSTED` is `true`.

## Safety (public repository)

* The job runs only for branches of this repository (`head.repo.full_name == github.repository`): a pull request
  from a fork never reaches this machine. Keep *Settings → Actions → General → Fork pull request workflows* on
  "Require approval for all external contributors".
* The runner runs as `lambda`, without sudo in the job (nothing in the workflow needs it); it reads/writes only the
  checkout, `/srv/scratch/lc214-ci.*` (temporary) and the database `lambda_ci`. Audit rows go to `lambda.audit`
  under pipeline `lc214_ci`.
* Labels: `self-hosted, linux, lambdaserver`. One job at a time (the workflow's `concurrency`).

## Install (the owner, once)

    # 1. a registration token (valid 1 h), by the repository owner:
    gh api -X POST repos/engrodrigoa/lambda4/actions/runners/registration-token -q .token
    # 2. the runner (pin the version printed by https://github.com/actions/runner/releases):
    mkdir -p ~/actions-runner && cd ~/actions-runner
    curl -fsSLO https://github.com/actions/runner/releases/download/v<VERSION>/actions-runner-linux-x64-<VERSION>.tar.gz
    tar xzf actions-runner-linux-x64-<VERSION>.tar.gz
    ./config.sh --url https://github.com/engrodrigoa/lambda4 --token <TOKEN> --name lambdaserver \
                --labels lambdaserver --work _work --unattended
    sudo ./svc.sh install lambda && sudo ./svc.sh start
    # 3. turn the job on:
    gh variable set LC214_SELF_HOSTED --body true --repo engrodrigoa/lambda4

Remove: `sudo ./svc.sh stop && sudo ./svc.sh uninstall && ./config.sh remove --token <TOKEN>` and
`gh variable delete LC214_SELF_HOSTED`.

## Without the runner

The same gate runs by hand from any checkout on the server: `scripts/lc214_ci_gate.sh [--answers]`.
