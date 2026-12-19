"""The benchmark runs and keeps its headline result (small scenario, a few seconds)."""
from bench.simulate import Scenario, World, run_attribution, run_counter


def test_attribution_limits_blast_radius_without_more_false_quarantines():
    world = World(Scenario(jobs=3000, poison_rate=0.02, flaky_hosts=4, flaky_rate=0.3, seed=3))
    ours = run_attribution(world).summary()
    k3 = run_counter(world, 3).summary()
    assert ours["poison_recall"] == 1.0
    assert ours["fleet_crashes_per_poison_job"] < 1.1 < k3["fleet_crashes_per_poison_job"]
    assert ours["innocent_quarantined_per_10k"] <= k3["innocent_quarantined_per_10k"]


def test_both_policies_see_the_same_draws():
    world = World(Scenario(jobs=10, seed=1))
    host = world.fleet_host(3, 1)
    assert world.draw(3, 1, host) == world.draw(3, 1, host)
