"""P8 distinguishes RFM approxQuantile rank error from profile accuracy."""
from pathlib import Path
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from verify_reproduction_bundle import quantile_rank_check
class QuantileContract(unittest.TestCase):
    def test_documented_rank_error_boundary_and_rejection(self):
        values=list(range(10000))
        quantile_rank_check(values,4996,.5,.001)
        quantile_rank_check(values,2496,.25,.001)
        with self.assertRaises(ValueError):quantile_rank_check(values,4996,.5,.0001)
        with self.assertRaises(ValueError):quantile_rank_check(values,4900,.5,.001)
        with self.assertRaises(ValueError):quantile_rank_check(values,float('nan'),.5,.001)
if __name__=='__main__':unittest.main()
