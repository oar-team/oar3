# coding: utf-8
"""
Tests of the energy field (4th value) of the quotas rules.

    quotas[queue, project, job_type, user] = [int, int, float, int];
                                               |    |     |      |
              maximum used resources ----------+    |     |      |
              maximum number of running jobs -------+     |      |
              maximum resources times (hours) ------------+      |
              energy budget of the period ------------------------+
"""

from codecs import open
from tempfile import mkstemp

import pytest
from procset import ProcSet

from oar.kao.quotas import Calendar, Quotas
from oar.kao.scheduling import schedule_id_jobs_ct
from oar.kao.slot import Slot, SlotSet
from oar.lib.globals import init_oar
from oar.lib.job_handling import JobPseudo
from oar.lib.resource import ResourceSet

config, engine = init_oar(no_db=True)
config["LOG_FILE"] = ":stderr:"


@pytest.fixture(scope="module", autouse=True)
def oar_conf(request):
    config["QUOTAS"] = "yes"

    def remove_quotas():
        config["QUOTAS"] = "no"
        Quotas.enabled = False
        Quotas.calendar = None

    request.addfinalizer(remove_quotas)


@pytest.fixture(scope="function", autouse=True)
def reset_quotas():
    Quotas.enabled = False
    Quotas.calendar = None
    Quotas.default_rules = {}
    Quotas.job_types = ["*"]


def schedule_one_job(user="toto", nb_nodes=2, walltime=60):
    """32 resources, 4 nodes of 8; one job of nb_nodes nodes"""
    res = ProcSet((1, 32))
    ResourceSet.default_itvs = ProcSet((1, 32))
    ss = SlotSet(Slot(1, 0, 0, ProcSet((1, 32)), 0, 100))
    all_ss = {"default": ss}
    hy = {"node": [ProcSet(*x) for x in [[(1, 8)], [(9, 16)], [(17, 24)], [(25, 32)]]]}
    job = JobPseudo(id=1, queue="default", user=user, project="")
    job.simple_req(("node", nb_nodes), walltime, res)
    schedule_id_jobs_ct(all_ss, {1: job}, hy, [1], 20)
    return job


# Parsing: Quotas.quotas_rules_fromJson


def test_quotas_rules_fromJson_energyAware():
    """
    Alternative to test_quotas_rules_fromJson (test_quotas.py) with energyAware
    """
    quotas_rules_json = {
        "*,*,*,john": [100, "ALL", "0.5*ALL", "50"],
        "*,projA,*,*": ["34.5", "ALL", "2*ALL", "100"],
    }

    quotas_rules = Quotas.quotas_rules_fromJson(quotas_rules_json, 100)
    # print(quotas_rules)

    assert ("*", "*", "*", "john") in quotas_rules and (
        "*",
        "projA",
        "*",
        "*",
    ) in quotas_rules
    assert quotas_rules[("*", "*", "*", "john")] == [100, 100, 180000, 50]
    assert quotas_rules[("*", "projA", "*", "*")] == [34, 100, 720000, 100]


def test_quotas_rules_fromJson_mixed_3_and_4_fields():
    """A rule without energy field keeps 3 values."""
    quotas_rules_json = {
        "*,*,*,john": [100, -1, -1],
        "*,*,*,alice": [100, -1, -1, 50],
    }

    quotas_rules = Quotas.quotas_rules_fromJson(quotas_rules_json, 100)

    assert quotas_rules[("*", "*", "*", "john")] == [100, -1, -3600]
    assert quotas_rules[("*", "*", "*", "alice")] == [100, -1, -3600, 50]


# Classical quotas still work with a 4th field


def test_quotas_nb_res_rule_with_energy_field():
    """Same as test_quotas_one_job_rule_nb_res_1, with an energy field:
    the nb resources limit still refuses the job."""
    Quotas.enabled = True
    Quotas.default_rules = {("*", "*", "*", "/"): [1, -1, -1, 50]}

    job = schedule_one_job(nb_nodes=2)

    assert job.res_set == ProcSet()


def test_quotas_nb_res_rule_with_energy_field_allows_job():
    """Same as test_quotas_one_job_rule_nb_res_2, with an energy field."""
    Quotas.enabled = True
    Quotas.default_rules = {("*", "*", "*", "/"): [16, -1, -1, 50]}

    job = schedule_one_job(nb_nodes=2)

    assert job.res_set == ProcSet((1, 16))
    assert job.start_time == 0


def test_quotas_energy_field_alone_does_not_block():
    """The energy budget is not checked by Quotas.check (Energy budget plugin)."""
    Quotas.enabled = True
    Quotas.default_rules = {("*", "*", "*", "/"): [-1, -1, -1, 0]}

    job = schedule_one_job(nb_nodes=2)

    assert job.res_set == ProcSet((1, 16))


# Loading the rules (file and temporal calendar)


def test_quotas_file_energy_field_refused_without_calendar():
    """No period in the "quotas" section: an energy budget is refused."""
    _, quotas_file_name = mkstemp()
    config["QUOTAS_CONF_FILE"] = quotas_file_name
    with open(quotas_file_name, "w", encoding="utf-8") as quotas_fd:
        quotas_fd.write(
            '{"quotas": {"*,*,*,toto": [1,-1,-1,50],"*,*,*,john": [150,-1,-1]}}'
        )

    with pytest.raises(SystemExit) as exit_info:
        Quotas.enable(config)

    assert exit_info.value.code == 1
    assert Quotas.default_rules == {}


def test_quotas_file_with_energy_field_in_temporal_rules():
    _, quotas_file_name = mkstemp()
    config["QUOTAS_CONF_FILE"] = quotas_file_name
    config["QUOTAS_PERIOD"] = 7 * 86400
    with open(quotas_file_name, "w", encoding="utf-8") as quotas_fd:
        quotas_fd.write(
            '{"periodical": [["* * * *", "quotas_all", "all the time"]],'
            '"quotas_all": {"*,*,*,toto": [1,-1,-1,50]},'
            '"quotas": {"*,*,*,john": [150,-1,-1]}}'
        )

    Quotas.enable(config)

    all_rules = Quotas.calendar.quotas_rules_list[
        Quotas.calendar.quotas_rules2id["quotas_all"]
    ]
    assert all_rules[("*", "*", "*", "toto")] == [1, -1, -3600, 50]
    assert Quotas.default_rules[("*", "*", "*", "john")] == [150, -1, -3600]


def test_calendar_with_energy_field():
    rules = {
        "periodical": [
            ["08:00-19:00 mon-fri * *", "quotas_day", "workdays"],
            ["* * * *", "quotas_free", "other"],
        ],
        "quotas_day": {"*,*,*,*": [-1, -1, -1, 800], "*,*,*,/": [-1, -1, -1, "60"]},
        "quotas_free": {"*,*,*,*": [-1, -1, -1]},
    }
    config["QUOTAS_PERIOD"] = 7 * 86400

    calendar = Calendar(rules, config)

    day_rules = calendar.quotas_rules_list[calendar.quotas_rules2id["quotas_day"]]
    free_rules = calendar.quotas_rules_list[calendar.quotas_rules2id["quotas_free"]]
    assert day_rules[("*", "*", "*", "*")] == [-1, -1, -3600, 800]
    assert day_rules[("*", "*", "*", "/")] == [-1, -1, -3600, 60]
    assert free_rules[("*", "*", "*", "*")] == [-1, -1, -3600]
