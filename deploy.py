import os

from prefect.blocks.system import Secret
from prefect.events import DeploymentEventTrigger

from flows import coleta_climatica, indenizacao


def configure_secret() -> None:
    api_key = os.getenv("OPENWEATHER_API_KEY")
    if not api_key:
        raise RuntimeError(
            "OPENWEATHER_API_KEY nao definida para configurar o Secret Block"
        )
    Secret(value=api_key).save("openweather-api", overwrite=True)


def deploy() -> None:
    configure_secret()
    coleta_climatica.deploy(
        name="coleta-diaria",
        work_pool_name="calango-pool",
        cron="0 6 * * *",
        timezone="America/Sao_Paulo",
        image="calango-prefect:latest",
        build=False,
        push=False,
    )
    indenizacao.deploy(
        name="indenizacao-diaria",
        work_pool_name="calango-pool",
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
