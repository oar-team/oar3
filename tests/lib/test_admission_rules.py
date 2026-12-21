# coding: utf-8
import os

import pytest
from sqlalchemy.orm import scoped_session, sessionmaker

from oar.lib.database import ephemeral_session
from oar.lib.job_handling import insert_job
from oar.lib.models import Queue, Resource
from oar.lib.submission import JobParameters, apply_admission_rules, check_reservation


@pytest.fixture(scope="function", autouse=True)
def minimal_db_initialization(request, setup_config):
    config, engine = setup_config
    session_factory = sessionmaker(bind=engine)
    scoped = scoped_session(session_factory)

    config["ADMISSION_RULES_IN_FILES"] = "yes"
    config["ADMISSION_RULES_PATH"] = (
        os.path.dirname(__file__) + "/etc/oar/admission_rules.d/"
    )

    with ephemeral_session(scoped, engine, bind=engine) as session:
        # add some resources
        for i in range(15):
            Resource.create(session, network_address="localhost")

        Queue.create(session, name="default")
        yield session

    config["ADMISSION_RULES_IN_FILES"] = "no"
    config["ADMISSION_RULES_PATH"] = (
        os.path.dirname(__file__) + "/etc/oar/admission_rules.d/"
    )


def default_job_parameters(config, **kwargs):
    default_job_params = {
        "job_type": "PASSIVE",
        "resource": None,
        "name": "yop",
        "project": "yop",
        "command": "sleep",
        "info_type": "",
        "queue": None,
        "properties": "",
        "checkpoint": 0,
        "signal": 12,
        "notify": "",
        "types": None,
        "directory": "/tmp",
        "dependencies": None,
        "stdout": None,
        "stderr": None,
        "hold": None,
        "initial_request": "foo",
        "user": "alice",
        "array_id": 0,
        "start_time": 0,
    }

    if kwargs:
        for key, value in kwargs.items():
            default_job_params[key] = value

    return JobParameters(config, **default_job_params)


def test_01_default_queue(minimal_db_initialization, setup_config):
    config, _ = setup_config

    job_parameters = default_job_parameters(
        config,
    )
    apply_admission_rules(minimal_db_initialization, config, job_parameters)
    assert job_parameters.queue == "default"


def test_02_prevent_root_oar_toSubmit_ok(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(config, user="alice")
    apply_admission_rules(minimal_db_initialization, config, job_parameters)


def test_02_prevent_root_oar_toSubmit_bad(minimal_db_initialization, setup_config):
    config, _ = setup_config

    job_parameters = default_job_parameters(config, user="oar")
    with pytest.raises(Exception):
        apply_admission_rules(minimal_db_initialization, config, job_parameters)


def test_03_avoid_jobs_on_resources_in_drain_mode(
    minimal_db_initialization, setup_config
):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config,
    )
    apply_admission_rules(minimal_db_initialization, config, job_parameters)
    assert job_parameters.properties_applied_after_validation == "drain='NO'"


def test_04_submit_in_admin_queue(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(config, user="yop", queue="admin")
    with pytest.raises(Exception):
        apply_admission_rules(minimal_db_initialization, config, job_parameters)


def test_05_filter_bad_resources(minimal_db_initialization, setup_config):
    config, _ = setup_config
    # job_parameters.resource_request
    # [([{'property': '', 'resources': [{'resource': 'switch', 'value': '2'}, {'resource': 'resource_id', 'value': '10'}]}, {'property': "lic_type = 'mathlab'", 'resources': [{'resource': 'state', 'value': '2'}]}], 216000)]
    job_parameters = default_job_parameters(
        config,
        resource=["/nodes=2/cpu=10+{lic_type = 'mathlab'}/state=2, walltime = 60"],
    )

    with pytest.raises(Exception):
        apply_admission_rules(minimal_db_initialization, config, job_parameters)


def test_06_formatting_besteffort(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(config, queue="besteffort")
    apply_admission_rules(minimal_db_initialization, config, job_parameters, r"06.*")
    assert job_parameters.types == ["besteffort"]
    job_parameters = default_job_parameters(config, types=["besteffort"])
    apply_admission_rules(minimal_db_initialization, config, job_parameters, r"06.*")
    assert job_parameters.queue == "besteffort"
    assert job_parameters.properties == "besteffort = 'YES'"
    job_parameters = default_job_parameters(
        config, properties="yop=yop", queue="besteffort"
    )
    apply_admission_rules(minimal_db_initialization, config, job_parameters, r"06.*")
    assert job_parameters.properties == "(yop=yop) AND besteffort = 'YES'"


def test_07_besteffort_advance_reservation(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config,
        queue="besteffort",
        reservation_date=check_reservation("2018-09-19 09:59:00"),
    )
    with pytest.raises(Exception):
        apply_admission_rules(minimal_db_initialization, config, job_parameters)


def test_08_formatting_deploy(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config, properties="yop=yop", types=["deploy"], resource=["network_address=1"]
    )
    apply_admission_rules(minimal_db_initialization, config, job_parameters, r"08.*")
    assert job_parameters.properties == "(yop=yop) AND deploy = 'YES'"


def test_09_prevent_deploy_on_non_entire_nodes(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config, types=["deploy"], resource=["/cpu=2, walltime = 60"]
    )
    with pytest.raises(Exception):
        apply_admission_rules(minimal_db_initialization, config, job_parameters)


# def test_10_desktop_computingèforamttingr():
# desktop_computing jobs in OAR3 is not entirely supported
# Force desktop_computing jobs to go on nodes with the desktop_computing property


def test_11_advance_reservation_limitation(minimal_db_initialization, setup_config):
    config, _ = setup_config
    insert_job(
        minimal_db_initialization,
        res=[(60, [("resource_id=2", "")])],
        reservation="toSchedule",
        user="yop",
    )
    insert_job(
        minimal_db_initialization,
        res=[(60, [("resource_id=2", "")])],
        reservation="toSchedule",
        user="yop",
    )
    job_parameters = default_job_parameters(
        config, user="yop", reservation_date=check_reservation("2018-09-19 09:59:00")
    )
    with pytest.raises(Exception):
        apply_admission_rules(minimal_db_initialization, config, job_parameters)


def test_13_default_walltime(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(config, resource=["/nodes=2/cpu=10"])

    apply_admission_rules(minimal_db_initialization, config, job_parameters)
    print(job_parameters.resource_request)
    assert job_parameters.resource_request[0][1] == 7200


def test_14_interactive_max_walltime(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config, job_type="INTERACTIVE", resource=["/nodes=2/core=10, walltime=14:00:00"]
    )
    apply_admission_rules(minimal_db_initialization, config, job_parameters)
    print(job_parameters.resource_request)
    assert job_parameters.resource_request[0][1] == 43200


def test_15_check_types(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config, types=["idempotent", "cosystem=bug"]
    )
    with pytest.raises(Exception):
        apply_admission_rules(minimal_db_initialization, config, job_parameters)


def test_16_default_resource_property(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config, resource=["/nodes=2/core=10+{lic='yop'}/n=1, walltime=14:00:00"]
    )
    apply_admission_rules(minimal_db_initialization, config, job_parameters, r"^OFF_.*")
    print(job_parameters.resource_request[0][0][1]["property"])
    assert job_parameters.resource_request[0][0][0]["property"] == "type='default'"
    assert (
        job_parameters.resource_request[0][0][1]["property"]
        == "(lic='yop') AND type='default'"
    )


def test_17_energy_budget(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(config, types=["besteffort"])
    apply_admission_rules(
        minimal_db_initialization, config, job_parameters, r"^OFF_17.*"
    )
    assert job_parameters.types == ["besteffort", "assign=energy_budget"]


def test_20_job_properties_cputype(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config,
    )

    apply_admission_rules(
        minimal_db_initialization, config, job_parameters, r"^OFF_20.*"
    )
    print(job_parameters.properties)
    assert job_parameters.properties == "cputype = 'westmere'"

    job_parameters = default_job_parameters(config, properties="t='e'")
    apply_admission_rules(
        minimal_db_initialization, config, job_parameters, r"^OFF_20.*"
    )
    print(job_parameters.properties)
    assert job_parameters.properties == "(t='e') AND cputype = 'westmere'"


def test_21_add_sequential_constraint(minimal_db_initialization, setup_config):
    config, _ = setup_config
    job_parameters = default_job_parameters(
        config,
        resource=["resource_id=2,walltime=50:00:00", "resource_id=12,walltime=1:00:00"],
    )
    apply_admission_rules(
        minimal_db_initialization, config, job_parameters, r"^OFF_21.*"
    )
    print(job_parameters.properties)
    assert job_parameters.properties == "sequentiel = 'YES'"
