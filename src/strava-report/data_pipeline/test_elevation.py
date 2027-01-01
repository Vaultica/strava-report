#!/usr/bin/env python3
"""Tests for the shared elevation sampler."""

import json
import unittest

from elevation import sample_by_fraction, sample_native, sample_step, sampled_indexes


class TestSampler(unittest.TestCase):

  def test_step_contract_matches_client(self):
    # Client: step = max(1, floor(N/150)); samples at i % step == 0.
    for n in (1, 100, 150, 151, 300, 1200, 9000):
      step = sample_step(n)
      self.assertEqual(step, max(1, n // 150))
      self.assertEqual(list(sampled_indexes(n)), list(range(0, n, step)))

  def test_sample_native(self):
    # n=3 -> step 1, all points kept.
    self.assertEqual(sample_native([1.0, 2.0, 3.0]), json.dumps([1.0, 2.0, 3.0]))
    vals = [float(i) for i in range(1000)]
    out = json.loads(sample_native(vals))
    idxs = list(sampled_indexes(1000))
    self.assertEqual(len(out), len(idxs))
    self.assertEqual(out[0], 0.0)
    self.assertEqual(out[-1], float(idxs[-1]))
    # None anywhere in the sampled window -> None (fallback path).
    vals[0] = None
    self.assertIsNone(sample_native(vals))
    self.assertIsNone(sample_native([1.0]))

  def test_sample_by_fraction(self):
    stream = [float(i) for i in range(101)]  # 0..100
    self.assertEqual(
        json.loads(sample_by_fraction(stream, [0.0, 0.5, 1.0])),
        [0.0, 50.0, 100.0],
    )
    self.assertIsNone(sample_by_fraction([1.0], [0.0, 1.0]))
    self.assertIsNone(sample_by_fraction([1.0, None], [0.0, 1.0]))


if __name__ == '__main__':
  unittest.main()
