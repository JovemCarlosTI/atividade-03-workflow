import os

from prefect.blocks.system import Secret
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.exceptions import ObjectNotFound
from prefect.events import DeploymentEventTrigger
from prefect.schedules import Cron
from prefect_docker.worker import DockerWorker

from flows import coleta_climatica, indenizacao


WORK_POOL_NAME = "calango-docker-pool"
FLOW_JOB_VARIABLES = {
    "networks": ["calango-prefect"],
    "volumes": ["calango-audit:/app/audit"],
    "image_pull_policy": "IfNotPresent",
}


def ensure_work_pool() -> None:
    with get_client(sync_client=True) as client:
        try:
            pool = client.read_work_pool(WORK_POOL_NAME)
        except ObjectNotFound:
            client.create_work_pool(
                WorkPoolCreate(
                    name=WORK_POOL_NAME,
                    type=DockerWorker.type,
                    base_job_template=DockerWorker.get_default_base_job_template(),
                )
            )
        else:
            if pool.type != DockerWorker.type:
                raise RuntimeError(
                    f"Work pool {WORK_POOL_NAME!r} precisa ser do tipo docker"
                )


def configure_secret() -> None:
    api_key = os.getenv("OPENWEATHER_API_KEY")
    if not api_key:
        raise RuntimeError(
            "OPENWEATHER_API_KEY nao definida para configurar o Secret Block"
        )
    Secret(value=api_key).save("openweather-api", overwrite=True)


def deploy() -> None:
    ensure_work_pool()
    configure_secret()
    coleta_climatica.deploy(
        name="coleta-diaria",
        work_pool_name=WORK_POOL_NAME,
        schedules=[Cron("0 6 * * *", timezone="America/Sao_Paulo")],
        job_variables=FLOW_JOB_VARIABLES,
        image="calango-prefect:latest",
        build=False,
        push=False,
    )
    indenizacao.deploy(
        name="indenizacao-diaria",
        work_pool_name=WORK_POOL_NAME,
        job_variables=FLOW_JOB_VARIABLES,
        image="calango-prefect:latest",
        build=False,
        push=False,
        triggers=[
            DeploymentEventTrigger(
                expect={"prefect.flow-run.Completed"},
                match_related={"prefect.resource.name": "coleta-diaria"},
            )
        ],
    )
    print("Deployments criados: coleta-diaria e indenizacao-diaria")


if __name__ == "__main__":
    deploy()
