"""Tests for pipeline/: the scripts parse, a dry run prints every step in order, and step selection works.
Nothing is sent to Google Cloud or Atlas (DRY_RUN=1 only prints the commands).

    pytest -q tests/test_pipeline.py
"""
import os
import re
import subprocess

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..")
P = os.path.join(ROOT, "pipeline")
ORDER = ["parse_raw.py", "business_month.py", "silver_inspections.py", "match_qc.py", "silver_inspections.py",
         "gold_inspections.py", "gold_model_table.py", "train_lr.py", "compare_models.py", "score_distribution.py",
         "score_tiers.py", "gold_serving.py", "load_atlas.py", "create_search_index.py"]


@pytest.fixture()
def env(tmp_path):
    f = tmp_path / ".env"
    f.write_text("RC_BUCKET=gs://test-bucket/\nRC_PROJECT=test\n"
                 "MONGODB_URI_READER=mongodb+srv://reader:secret@host/?retryWrites=true&w=majority\n")
    return {**os.environ, "RC_ENV_FILE": str(f), "RC_LOG_DIR": str(tmp_path / "logs"), "DRY_RUN": "1",
            "RC_SERVING_CACHE": str(tmp_path / "cache"), "RC_TMP": str(tmp_path / "tmp")}


def sh(args, env):
    r = subprocess.run(["bash", *args], capture_output=True, text=True, env=env, cwd=ROOT)
    assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
    return r.stdout


@pytest.mark.parametrize("f", sorted(x for x in os.listdir(P) if x.endswith(".sh")))
def test_scripts_parse(f):
    assert subprocess.run(["bash", "-n", os.path.join(P, f)]).returncode == 0


def test_dry_run_runs_every_step_in_order(env):
    out = sh([os.path.join(P, "run_all.sh"), "--dry-run"], env)
    cmds = [l for l in out.splitlines() if l.startswith("+ ")]
    seen = [m for l in cmds for m in re.findall(r"[a-z_]+\.py", l) if m in ORDER]
    pos, i = [], 0
    for job in ORDER:                                   # every job appears, in pipeline order
        i = seen.index(job, i); pos.append(i); i += 1
    assert pos == sorted(pos)
    assert sum("code/parse_raw.py --cluster" in l for l in cmds) == 5   # one parse job per state
    assert sum("code/train_lr.py --cluster" in l for l in cmds) == 3
    assert any("clusters delete" in l for l in cmds)     # the cluster is always deleted
    assert "reader:secret" not in out and "mongodb+srv" not in out  # connection strings are never printed


def test_only_one_step(env):
    out = sh([os.path.join(P, "02_spark.sh"), "--only", "serving"], env)
    jobs = re.findall(r"code/([a-z_]+\.py) --cluster", out)
    assert jobs == ["gold_serving.py"]
    assert "--validation gs://test-bucket/validation" in out


def test_from_step(env):
    out = sh([os.path.join(P, "02_spark.sh"), "--from", "tiers"], env)
    assert re.findall(r"code/([a-z_]+\.py) --cluster", out) == ["score_tiers.py", "score_tiers.py", "gold_serving.py"]


def test_unknown_step_fails(env):
    r = subprocess.run(["bash", os.path.join(P, "02_spark.sh"), "--only", "nope"], capture_output=True, text=True,
                       env=env, cwd=ROOT)
    assert r.returncode != 0 and "unknown step" in r.stderr
