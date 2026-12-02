"""Exercise existing behavioural tests against candidate publication SQL, retaining the original live API."""

import sys
import unittest
from pathlib import Path
from tuned_scale_assessment import install_candidate

project = Path(sys.argv[1]).resolve()
install_candidate(project, Path(sys.argv[2]).resolve(), freeze_http=False)
suite = unittest.defaultTestLoader.discover(str(project / "tests"))
result = unittest.TextTestRunner(verbosity=2).run(suite)
raise SystemExit(0 if result.wasSuccessful() else 1)
