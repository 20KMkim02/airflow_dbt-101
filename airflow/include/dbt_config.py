"""Shared Cosmos config so every dbt DAG points at the same project, profile and dbt binary."""

from pathlib import Path

from cosmos import ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode, SourceRenderingBehavior, TestIndirectSelection
from cosmos.profiles import PostgresUserPasswordProfileMapping

DBT_PROJECT_PATH = Path("/opt/airflow/dbt/demo_project")
# dbt lives in its own venv (see Dockerfile) so its deps never clash with Airflow's
DBT_EXECUTABLE = "/home/airflow/dbt_venv/bin/dbt"

project_config = ProjectConfig(DBT_PROJECT_PATH)

# Credentials come from the Airflow connection, not from profiles.yml
profile_config = ProfileConfig(
    profile_name="demo_project",
    target_name="airflow",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_conn",
        profile_args={"schema": "public"},
    ),
)

# Always call the dbt binary as a subprocess. Cosmos would otherwise pick DBT_RUNNER because
# PYTHONPATH=/opt/airflow makes the project folder /opt/airflow/dbt importable as "dbt".
execution_config = ExecutionConfig(
    dbt_executable_path=DBT_EXECUTABLE,
    invocation_mode=InvocationMode.SUBPROCESS,
    # `dbt test --select th_provinces` must not also run relationships tests of models outside this DAG
    test_indirect_selection=TestIndirectSelection.CAUTIOUS,
)


def render_config(select: list[str], exclude: list[str] | None = None) -> RenderConfig:
    return RenderConfig(
        select=select,
        exclude=exclude or [],
        dbt_executable_path=DBT_EXECUTABLE,
        invocation_mode=InvocationMode.SUBPROCESS,
        # Render sources as tasks so `dbt source freshness` runs before staging
        source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
        # Tests that touch >1 node (e.g. relationships to a seed) run after all their parents
        should_detach_multiple_parents_tests=True,
    )
