import unittest

import numpy as np

from ray.rllib.utils.filter import NoFilter, RunningStat


class _BadArray:
    def __array__(self, dtype=None, copy=None):
        raise TypeError("cannot convert")


class TestNoFilter(unittest.TestCase):
    def test_failed_array_conversion_error_message(self):
        value = _BadArray()

        with self.assertRaisesRegex(ValueError, "Failed to convert to array:"):
            NoFilter()(value)


class TestRunningStat(unittest.TestCase):
    def test_delta_welford_merge_across_sync_rounds(self):
        """Multi-round distributed sync matches exact sequential mean and variance."""
        rng = np.random.default_rng(42)
        rounds = [
            (
                rng.normal(loc=10.0, scale=2.0, size=(20, 3)),
                rng.normal(loc=12.0, scale=3.0, size=(25, 3)),
            ),
            (
                rng.normal(loc=11.0, scale=1.5, size=(30, 3)),
                rng.normal(loc=14.0, scale=2.5, size=(1, 3)),
            ),
            (
                np.empty((0, 3)),
                rng.normal(loc=9.0, scale=2.0, size=(15, 3)),
            ),
        ]

        driver = RunningStat((3,))
        workers = [RunningStat((3,)), RunningStat((3,))]
        seen = []

        for round_batches in rounds:
            for worker, batch in zip(workers, round_batches):
                for x in batch:
                    worker.push(x)
                if len(batch) > 0:
                    seen.append(batch)

            for worker in workers:
                driver.update(worker)

            all_samples = np.concatenate(seen, axis=0)
            self.assertEqual(driver.n, len(all_samples))
            np.testing.assert_allclose(
                driver.mean, np.mean(all_samples, axis=0), rtol=1e-6
            )
            np.testing.assert_allclose(
                driver.var, np.var(all_samples, axis=0, ddof=1), rtol=1e-5
            )

            # Broadcast merged driver state (zeroed deltas) back to workers,
            # matching ConnectorV2 MeanStdFilter.merge_states() -> set_state().
            synced_state = driver.to_state()
            workers = [RunningStat.from_state(synced_state) for _ in workers]

    def test_constant_observations_stay_constant_after_sync(self):
        """Constant observations across sync rounds keep mean exact and variance 0."""
        obs = np.array([10.0, -5.0])
        driver = RunningStat((2,))
        worker = RunningStat((2,))

        for round_idx in range(1, 4):
            for _ in range(10):
                worker.push(obs)
            driver.update(worker)

            self.assertEqual(driver.n, 10 * round_idx)
            np.testing.assert_allclose(driver.mean, obs, atol=1e-6)
            np.testing.assert_allclose(driver.var, np.zeros(2), atol=1e-6)

            worker = RunningStat.from_state(driver.to_state())

    def test_scalar_shape_delta_merge_after_sync(self):
        """0-D scalar RunningStat maintains independent delta stats after sync."""
        round1 = [10.0, 12.0, 14.0]
        round2 = [16.0, 20.0]

        driver = RunningStat(())
        worker = RunningStat(())
        for x in round1:
            worker.push(x)
        driver.update(worker)

        worker = RunningStat.from_state(driver.to_state())
        for x in round2:
            worker.push(x)
        driver.update(worker)

        all_samples = np.array(round1 + round2)
        self.assertEqual(driver.n, len(all_samples))
        np.testing.assert_allclose(driver.mean, np.mean(all_samples), rtol=1e-6)
        np.testing.assert_allclose(driver.var, np.var(all_samples, ddof=1), rtol=1e-5)

    def test_single_sample_delta_after_sync(self):
        """First push after sync initializes delta mean and zeros delta sum_sq_diff."""
        driver = RunningStat((2,))
        worker = RunningStat((2,))
        for x in ([2.0, 4.0], [6.0, 8.0]):
            worker.push(np.array(x))
        driver.update(worker)

        worker = RunningStat.from_state(driver.to_state())
        new_sample = np.array([10.0, 14.0])
        worker.push(new_sample)

        self.assertEqual(worker.num_pushes_delta, 1)
        np.testing.assert_allclose(worker.mean_delta_array, new_sample, atol=1e-12)
        np.testing.assert_allclose(
            worker.sum_sq_diff_delta_array, np.zeros(2), atol=1e-12
        )

        driver.update(worker)
        all_samples = np.array([[2.0, 4.0], [6.0, 8.0], [10.0, 14.0]])
        self.assertEqual(driver.n, 3)
        np.testing.assert_allclose(driver.mean, np.mean(all_samples, axis=0), rtol=1e-6)
        np.testing.assert_allclose(
            driver.var, np.var(all_samples, axis=0, ddof=1), rtol=1e-5
        )


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
