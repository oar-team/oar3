# Energy budget (oar-team/oar3-plugins?ref=Energy_budget): every job is placed by the assign function of
# the energy budget plugin, which checks the energy budget of the temporal
# quotas windows. Needs EXTRA_METASCHED="energy_budget" in oar.conf.
types.append("assign=energy_budget")  # noqa: F821
